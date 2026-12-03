# API-Rate-Limit-Aware Batch Sync Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a reusable Python `asyncio` batch sync engine with adaptive API rate-limit handling, SQLite checkpointing, CLI + local mock rate-limited server, and a complete `README.md`.

**Architecture:** Modular `batch_sync` package built on `asyncio`, `httpx`, and `aiosqlite`. `AdaptiveRateLimiter` coordinates token-bucket pacing and header-driven global cooldowns; `BatchSyncEngine` chunks pending items, bounds concurrency with `asyncio.Semaphore`, separates `429` rate-limit retries from transient error retries, supports partial per-item batch results, and persists state in `SQLiteCheckpointStore`.

**Tech Stack:** Python 3.9+, `httpx`, `aiosqlite`, `pytest`, `pytest-asyncio`, `ruff`, `hatchling`.

**Spec:** [2026-12-03-batch-sync-engine-design.md](file:///Users/harsh/%20API-Rate-Limit-Aware-Batch-Sync-Engine/docs/superpowers/specs/2026-12-03-batch-sync-engine-design.md)

## Global Constraints

- Python 3.9+ compatibility (tested on Python 3.9.6).
- Strictly zero comments in all `.py` files (no `#` comments and no docstrings).
- Proper styling and formatting enforced by `ruff check` and `ruff format`.
- Minimal dependencies (`httpx`, `aiosqlite`; `pytest`, `pytest-asyncio`, `ruff` for dev).
- Comprehensive `README.md` at repository root covering architecture, install, CLI, library API, and tests.

## Review Focus

- `Retry-After` as HTTP-date string vs. integer seconds: `parse_retry_after` must parse both numeric seconds and RFC 7231 HTTP-date values, clamping negative deltas to `0.0`.
- `X-RateLimit-Remaining: 0` on a `2xx` response: `AdaptiveRateLimiter.update_from_headers` must proactively set a global cooldown until `X-RateLimit-Reset` even when status is `200`.
- Partial batch response (`BatchResult` with mixed `succeeded_ids` and `failed_items`): `BatchSyncEngine` must mark succeeded items in SQLite immediately and retry only the failed subset so succeeded items are never re-sent.
- Concurrent workers hitting `429` simultaneously: `AdaptiveRateLimiter` must merge cooldowns with `max(existing_cooldown, new_cooldown)` so a shorter cooldown never overwrites a longer active cooldown.
- Resuming an interrupted run with the same `run_id`: `BatchSyncEngine` must skip items already marked `succeeded` in `SQLiteCheckpointStore` and only dispatch `pending`/`failed` items.

---

### Task 1: Project Scaffolding, Config, Models, and Tooling

**Files:**
- Create: `pyproject.toml`
- Create: `.gitignore`
- Create: `batch_sync/__init__.py`
- Create: `batch_sync/config.py`
- Create: `batch_sync/models.py`
- Test: `tests/test_models_config.py`

**Interfaces:**
- Produces:
  - `RateLimitConfig(requests_per_second: float = 5.0, burst_capacity: int = 10, default_cooldown_seconds: float = 1.0, max_cooldown_seconds: float = 60.0)`
  - `RetryConfig(max_rate_limit_retries: int = 10, max_error_retries: int = 3, base_delay_seconds: float = 0.5, max_delay_seconds: float = 30.0, jitter_ratio: float = 0.25)`
  - `SyncConfig(batch_size: int = 50, max_concurrency: int = 4, checkpoint_db_path: str = "sync_checkpoints.db", rate_limit: RateLimitConfig = ..., retry: RetryConfig = ...)`
  - `ItemStatus(str, Enum)` with `PENDING`, `SUCCEEDED`, `FAILED`, `DEAD_LETTER`
  - `SyncItem(item_id: str, payload: dict[str, Any])`
  - `ItemFailure(item_id: str, error: str, status_code: Optional[int] = None, retryable: bool = True)`
  - `BatchResult(succeeded_ids: list[str], failed_items: list[ItemFailure], status_code: int, headers: dict[str, str])`
  - `SyncRunStats(run_id: str, total: int, succeeded: int, failed: int, dead_letter: int, retries: int, elapsed_seconds: float)`

- [ ] **Step 1: Initialize git, `.gitignore`, `pyproject.toml`, and `.venv`**

Create `.gitignore` (ignoring `.venv/`, `__pycache__/`, `*.db`, `.pytest_cache/`, `.ruff_cache/`, `dist/`, `*.egg-info/`) and `pyproject.toml` with `hatchling` build backend, `httpx>=0.27`, `aiosqlite>=0.20`, `[project.scripts]` `batch-sync = "batch_sync.cli:main"`, `[project.optional-dependencies] dev = ["pytest>=8.0", "pytest-asyncio>=0.23", "ruff>=0.4"]`, and `[tool.ruff] line-length = 100`.
Run: `git init && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`

- [ ] **Step 2: Write the failing test**

```python
from batch_sync.config import RateLimitConfig, RetryConfig, SyncConfig
from batch_sync.models import BatchResult, ItemFailure, ItemStatus, SyncItem, SyncRunStats


def test_default_configs_and_models():
    cfg = SyncConfig()
    assert cfg.batch_size == 50
    assert cfg.max_concurrency == 4
    assert cfg.rate_limit.requests_per_second == 5.0
    assert cfg.retry.max_rate_limit_retries == 10
    assert cfg.retry.max_error_retries == 3

    item = SyncItem(item_id="1", payload={"name": "alpha"})
    failure = ItemFailure(item_id="2", error="timeout", status_code=504)
    result = BatchResult(
        succeeded_ids=[item.item_id],
        failed_items=[failure],
        status_code=207,
        headers={"X-RateLimit-Remaining": "4"},
    )
    stats = SyncRunStats(
        run_id="run-1",
        total=2,
        succeeded=1,
        failed=0,
        dead_letter=1,
        retries=2,
        elapsed_seconds=1.5,
    )
    assert ItemStatus.PENDING.value == "pending"
    assert result.succeeded_ids == ["1"]
    assert stats.dead_letter == 1
```

- [ ] **Step 3: Run test to verify it fails**

Run: `.venv/bin/pytest tests/test_models_config.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'batch_sync'`

- [ ] **Step 4: Implement `batch_sync/config.py`, `batch_sync/models.py`, and `batch_sync/__init__.py`**

Implement frozen/regular dataclasses and `ItemStatus(str, Enum)` using `from __future__ import annotations` and zero comments.

- [ ] **Step 5: Run test, ruff check, and commit**

Run: `.venv/bin/pytest tests/test_models_config.py -v && .venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
Expected: PASS
Commit: `git add .gitignore pyproject.toml batch_sync tests && git commit -m "chore: scaffold package, config, and models"`

---

### Task 2: Retry & Header Parsing Utilities

**Files:**
- Create: `batch_sync/retry.py`
- Test: `tests/test_retry.py`

**Interfaces:**
- Consumes: `RetryConfig` from `batch_sync.config`
- Produces:
  - `parse_retry_after(value: Optional[str], now: Optional[float] = None) -> Optional[float]`
  - `parse_rate_limit_reset(value: Optional[str], now: Optional[float] = None) -> Optional[float]`
  - `compute_backoff_delay(attempt: int, config: RetryConfig, rng: Optional[random.Random] = None) -> float`

- [ ] **Step 1: Write the failing tests**

```python
from datetime import datetime, timedelta, timezone
import random

from batch_sync.config import RetryConfig
from batch_sync.retry import compute_backoff_delay, parse_rate_limit_reset, parse_retry_after


def test_parse_retry_after_seconds_and_http_date():
    assert parse_retry_after("5") == 5.0
    assert parse_retry_after("-2") == 0.0
    assert parse_retry_after(None) is None
    assert parse_retry_after("invalid") is None

    now = 1_700_000_000.0
    future = datetime.fromtimestamp(now + 12, tz=timezone.utc).strftime(
        "%a, %d %b %Y %H:%M:%S GMT"
    )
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/test_retry.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'batch_sync.retry'`

- [ ] **Step 3: Implement `batch_sync/retry.py`**

Use `email.utils.parsedate_to_datetime` for HTTP-date parsing, distinguish epoch timestamps (`>= 1_000_000_000`) from relative seconds in `parse_rate_limit_reset`, and compute exponential backoff `min(max_delay, base * (2 ** attempt)) * (1 + uniform(-jitter, jitter))`. Zero comments.

- [ ] **Step 4: Run test, ruff, and commit**

Run: `.venv/bin/pytest tests/test_retry.py -v && .venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
Expected: PASS
Commit: `git add batch_sync/retry.py tests/test_retry.py && git commit -m "feat: add retry backoff and rate-limit header parsing"`

---

### Task 3: Adaptive Rate Limiter

**Files:**
- Create: `batch_sync/rate_limiter.py`
- Test: `tests/test_rate_limiter.py`

**Interfaces:**
- Consumes: `RateLimitConfig` from `batch_sync.config`; `parse_retry_after`, `parse_rate_limit_reset` from `batch_sync.retry`
- Produces:
  - `AdaptiveRateLimiter(config: RateLimitConfig, clock: Callable[[], float] = time.monotonic, wall_clock: Callable[[], float] = time.time, sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep)`
  - `async def acquire(self) -> None`
  - `async def update_from_headers(self, headers: Mapping[str, str], status_code: int) -> None`
  - `@property def cooldown_remaining(self) -> float`

- [ ] **Step 1: Write the failing tests**

```python
import asyncio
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/test_rate_limiter.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'batch_sync.rate_limiter'`

- [ ] **Step 3: Implement `batch_sync/rate_limiter.py`**

Implement `AdaptiveRateLimiter` with an `asyncio.Lock` protecting token refill, token consumption, and `_cooldown_until` (`max(self._cooldown_until, now + min(delay, max_cooldown_seconds))`). Case-insensitive header lookup. Zero comments.

- [ ] **Step 4: Run test, ruff, and commit**

Run: `.venv/bin/pytest tests/test_rate_limiter.py -v && .venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
Expected: PASS
Commit: `git add batch_sync/rate_limiter.py tests/test_rate_limiter.py && git commit -m "feat: implement adaptive token-bucket rate limiter"`

---

### Task 4: SQLite Checkpoint Store

**Files:**
- Create: `batch_sync/checkpoint.py`
- Test: `tests/test_checkpoint.py`

**Interfaces:**
- Consumes: `ItemStatus`, `SyncItem` from `batch_sync.models`
- Produces:
  - `SQLiteCheckpointStore(db_path: str)`
  - `async def initialize(self) -> None`
  - `async def close(self) -> None`
  - `async def register_run(self, run_id: str, items: Sequence[SyncItem]) -> None`
  - `async def get_pending_items(self, run_id: str) -> list[SyncItem]`
  - `async def mark_succeeded(self, run_id: str, item_ids: Sequence[str]) -> None`
  - `async def mark_failed(self, run_id: str, item_id: str, error: str, status_code: Optional[int], dead_letter: bool) -> None`
  - `async def get_run_summary(self, run_id: str) -> dict[str, int]`
  - `async def get_dead_letter_items(self, run_id: str) -> list[SyncItem]`
  - `async def requeue_dead_letter(self, run_id: str) -> int`

- [ ] **Step 1: Write the failing tests**

```python
import pytest

from batch_sync.checkpoint import SQLiteCheckpointStore
from batch_sync.models import SyncItem


@pytest.mark.asyncio
async def test_checkpoint_lifecycle_and_resume(tmp_path):
    db_path = str(tmp_path / "checkpoints.db")
    store = SQLiteCheckpointStore(db_path)
    await store.initialize()

    items = [
        SyncItem(item_id="1", payload={"v": 1}),
        SyncItem(item_id="2", payload={"v": 2}),
        SyncItem(item_id="3", payload={"v": 3}),
    ]
    await store.register_run("run-a", items)
    await store.mark_succeeded("run-a", ["1"])
    await store.mark_failed("run-a", "2", "bad gateway", 502, dead_letter=False)
    await store.mark_failed("run-a", "3", "fatal", 400, dead_letter=True)

    await store.register_run("run-a", items)
    pending = await store.get_pending_items("run-a")
    assert [item.item_id for item in pending] == ["2"]

    summary = await store.get_run_summary("run-a")
    assert summary == {"total": 3, "pending": 0, "succeeded": 1, "failed": 1, "dead_letter": 1}

    dlq = await store.get_dead_letter_items("run-a")
    assert [item.item_id for item in dlq] == ["3"]

    requeued = await store.requeue_dead_letter("run-a")
    assert requeued == 1
    pending_after = await store.get_pending_items("run-a")
    assert [item.item_id for item in pending_after] == ["2", "3"]

    await store.close()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/test_checkpoint.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'batch_sync.checkpoint'`

- [ ] **Step 3: Implement `batch_sync/checkpoint.py`**

Create `sync_runs` and `sync_items` tables with `(run_id, item_id)` primary key, WAL mode (`PRAGMA journal_mode=WAL`), `INSERT OR IGNORE` in `register_run` so resuming never overwrites existing item statuses, and JSON serialization for `payload`. Zero comments.

- [ ] **Step 4: Run test, ruff, and commit**

Run: `.venv/bin/pytest tests/test_checkpoint.py -v && .venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
Expected: PASS
Commit: `git add batch_sync/checkpoint.py tests/test_checkpoint.py && git commit -m "feat: add SQLite checkpoint store for resumable syncs"`

---

### Task 5: Batch Transport & Httpx Client

**Files:**
- Create: `batch_sync/client.py`
- Test: `tests/test_client.py`

**Interfaces:**
- Consumes: `BatchResult`, `ItemFailure`, `SyncItem` from `batch_sync.models`
- Produces:
  - `BatchTransport(Protocol)` with `async def send_batch(self, items: Sequence[SyncItem], idempotency_key: Optional[str] = None) -> BatchResult`
  - `HttpxBatchTransport(endpoint_url: str, headers: Optional[dict[str, str]] = None, timeout_seconds: float = 30.0, client: Optional[httpx.AsyncClient] = None, payload_builder: Optional[Callable[[Sequence[SyncItem]], Any]] = None, response_parser: Optional[Callable[[Sequence[SyncItem], httpx.Response], BatchResult]] = None)`

- [ ] **Step 1: Write the failing tests**

```python
import json
import httpx
import pytest

from batch_sync.client import HttpxBatchTransport
from batch_sync.models import SyncItem


@pytest.mark.asyncio
async def test_httpx_transport_handles_200_207_429_and_500():
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        mode = request.headers.get("X-Test-Mode", "ok")
        if mode == "ok":
            return httpx.Response(200, json={"succeeded": [i["item_id"] for i in body["items"]]})
        if mode == "partial":
            return httpx.Response(
                207,
                json={
                    "succeeded": ["1"],
                    "failed": [{"item_id": "2", "error": "invalid", "retryable": False}],
                },
            )
        if mode == "rate_limit":
            return httpx.Response(429, headers={"Retry-After": "2"}, json={"error": "slow down"})
        return httpx.Response(503, json={"error": "unavailable"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        items = [SyncItem("1", {"a": 1}), SyncItem("2", {"a": 2})]

        t_ok = HttpxBatchTransport("https://api.example.com/batch", client=client)
        res_ok = await t_ok.send_batch(items, idempotency_key="k1")
        assert res_ok.status_code == 200
        assert res_ok.succeeded_ids == ["1", "2"]
        assert res_ok.failed_items == []

        t_partial = HttpxBatchTransport(
            "https://api.example.com/batch", headers={"X-Test-Mode": "partial"}, client=client
        )
        res_partial = await t_partial.send_batch(items)
        assert res_partial.status_code == 207
        assert res_partial.succeeded_ids == ["1"]
        assert len(res_partial.failed_items) == 1
        assert res_partial.failed_items[0].retryable is False

        t_429 = HttpxBatchTransport(
            "https://api.example.com/batch", headers={"X-Test-Mode": "rate_limit"}, client=client
        )
        res_429 = await t_429.send_batch(items)
        assert res_429.status_code == 429
        assert len(res_429.failed_items) == 2
        assert all(f.retryable for f in res_429.failed_items)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/test_client.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'batch_sync.client'`

- [ ] **Step 3: Implement `batch_sync/client.py`**

Implement `BatchTransport` protocol and `HttpxBatchTransport` supporting default JSON payload `{"items": [{"item_id": ..., "payload": ...}]}`, `Idempotency-Key` header, `2xx`/`207` partial response parsing, `429`/`5xx` retryable mapping, and non-retryable `4xx` mapping. Zero comments.

- [ ] **Step 4: Run test, ruff, and commit**

Run: `.venv/bin/pytest tests/test_client.py -v && .venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
Expected: PASS
Commit: `git add batch_sync/client.py tests/test_client.py && git commit -m "feat: implement BatchTransport protocol and HttpxBatchTransport"`

---

### Task 6: Core Batch Sync Engine

**Files:**
- Create: `batch_sync/engine.py`
- Test: `tests/test_engine.py`

**Interfaces:**
- Consumes: `SyncConfig` (`config.py`), `AdaptiveRateLimiter` (`rate_limiter.py`), `compute_backoff_delay` (`retry.py`), `SQLiteCheckpointStore` (`checkpoint.py`), `BatchTransport` (`client.py`), `BatchResult`, `ItemFailure`, `SyncItem`, `SyncRunStats` (`models.py`)
- Produces:
  - `BatchSyncEngine(config: SyncConfig, transport: BatchTransport, checkpoint_store: Optional[SQLiteCheckpointStore] = None, rate_limiter: Optional[AdaptiveRateLimiter] = None)`
  - `async def sync(self, items: Iterable[SyncItem], run_id: Optional[str] = None) -> SyncRunStats`

- [ ] **Step 1: Write the failing tests**

```python
import pytest

from batch_sync.checkpoint import SQLiteCheckpointStore
from batch_sync.config import RateLimitConfig, RetryConfig, SyncConfig
from batch_sync.engine import BatchSyncEngine
from batch_sync.models import BatchResult, ItemFailure, SyncItem


class FakeTransport:
    def __init__(self):
        self.calls: list[list[str]] = []
        self.attempt = 0

    async def send_batch(self, items, idempotency_key=None) -> BatchResult:
        ids = [i.item_id for i in items]
        self.calls.append(ids)
        self.attempt += 1
        if self.attempt == 1:
            return BatchResult(
                succeeded_ids=[],
                failed_items=[ItemFailure(i, "rate limited", 429, True) for i in ids],
                status_code=429,
                headers={"Retry-After": "0"},
            )
        if self.attempt == 2 and len(ids) == 2:
            return BatchResult(
                succeeded_ids=[ids[0]],
                failed_items=[ItemFailure(ids[1], "transient", 503, True)],
                status_code=207,
                headers={},
            )
        return BatchResult(succeeded_ids=ids, failed_items=[], status_code=200, headers={})


@pytest.mark.asyncio
async def test_engine_handles_429_partial_retry_and_resume(tmp_path):
    db_path = str(tmp_path / "engine.db")
    cfg = SyncConfig(
        batch_size=2,
        max_concurrency=2,
        checkpoint_db_path=db_path,
        rate_limit=RateLimitConfig(requests_per_second=100.0, burst_capacity=100),
        retry=RetryConfig(
            max_rate_limit_retries=5,
            max_error_retries=2,
            base_delay_seconds=0.01,
            max_delay_seconds=0.05,
        ),
    )
    items = [SyncItem("1", {"v": 1}), SyncItem("2", {"v": 2}), SyncItem("3", {"v": 3})]
    transport = FakeTransport()
    engine = BatchSyncEngine(cfg, transport)

    stats = await engine.sync(items, run_id="run-1")
    assert stats.total == 3
    assert stats.succeeded == 3
    assert stats.dead_letter == 0
    assert stats.retries >= 2
    assert ["1"] not in transport.calls[2:]

    transport2 = FakeTransport()
    engine2 = BatchSyncEngine(cfg, transport2)
    resumed = await engine2.sync(items, run_id="run-1")
    assert resumed.succeeded == 3
    assert transport2.calls == []
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/test_engine.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'batch_sync.engine'`

- [ ] **Step 3: Implement `batch_sync/engine.py` and export public symbols in `batch_sync/__init__.py`**

Implement `BatchSyncEngine` with:
- Semaphore-bounded concurrent batch execution.
- Separate `rate_limit_retries` (on `status_code == 429`) and `error_retries` (on `5xx`/network exception).
- Immediate `mark_succeeded` for `result.succeeded_ids` and retrying only the `failed_items` that are `retryable`.
- Immediate `dead_letter` for non-retryable failures or exhausted retry budgets.
- `BatchSyncEngine` creates/closes its own `SQLiteCheckpointStore` if none was injected. Zero comments.

- [ ] **Step 4: Run test, ruff, and commit**

Run: `.venv/bin/pytest tests/test_engine.py -v && .venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
Expected: PASS
Commit: `git add batch_sync/engine.py batch_sync/__init__.py tests/test_engine.py && git commit -m "feat: implement BatchSyncEngine with rate-limit and partial-retry handling"`

---

### Task 7: Local Mock Rate-Limited Server & CLI

**Files:**
- Create: `batch_sync/mock_server.py`
- Create: `batch_sync/cli.py`
- Test: `tests/test_cli.py`

**Interfaces:**
- Consumes: `SyncConfig`, `RateLimitConfig`, `RetryConfig` (`config.py`), `HttpxBatchTransport` (`client.py`), `BatchSyncEngine` (`engine.py`), `SQLiteCheckpointStore` (`checkpoint.py`), `SyncItem` (`models.py`)
- Produces:
  - `MockRateLimitedServer(host: str = "127.0.0.1", port: int = 0, limit_per_window: int = 5, window_seconds: float = 1.0, failure_rate: float = 0.0)` with `async def start() -> str` (returns base URL) and `async def stop() -> None`
  - `main(argv: Optional[Sequence[str]] = None) -> int` in `batch_sync/cli.py` supporting subcommands `sync`, `status`, `retry-dead-letter`, and `demo`.

- [ ] **Step 1: Write the failing tests**

```python
import json
import pytest

from batch_sync.cli import main
from batch_sync.config import RateLimitConfig, RetryConfig, SyncConfig
from batch_sync.client import HttpxBatchTransport
from batch_sync.engine import BatchSyncEngine
from batch_sync.mock_server import MockRateLimitedServer
from batch_sync.models import SyncItem


@pytest.mark.asyncio
async def test_mock_server_end_to_end(tmp_path):
    server = MockRateLimitedServer(limit_per_window=2, window_seconds=0.2)
    base_url = await server.start()
    try:
        cfg = SyncConfig(
            batch_size=2,
            max_concurrency=2,
            checkpoint_db_path=str(tmp_path / "e2e.db"),
            rate_limit=RateLimitConfig(requests_per_second=10.0, burst_capacity=5),
            retry=RetryConfig(max_rate_limit_retries=8, base_delay_seconds=0.05),
        )
        items = [SyncItem(str(i), {"idx": i}) for i in range(6)]
        transport = HttpxBatchTransport(f"{base_url}/batch")
        engine = BatchSyncEngine(cfg, transport)
        stats = await engine.sync(items, run_id="e2e-run")
        assert stats.total == 6
        assert stats.succeeded == 6
        assert stats.dead_letter == 0
    finally:
        await server.stop()


def test_cli_demo_and_sync_status(tmp_path):
    db_path = str(tmp_path / "cli.db")
    input_file = tmp_path / "items.jsonl"
    input_file.write_text(
        "\n".join(json.dumps({"item_id": str(i), "payload": {"n": i}}) for i in range(4))
    )

    exit_code = main(["demo", "--count", "6", "--batch-size", "2", "--db", db_path])
    assert exit_code == 0

    status_code = main(["status", "--run-id", "demo-run", "--db", db_path])
    assert status_code == 0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/test_cli.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'batch_sync.mock_server'`

- [ ] **Step 3: Implement `batch_sync/mock_server.py` and `batch_sync/cli.py`**

Implement `MockRateLimitedServer` using `asyncio.start_server` (pure stdlib HTTP/1.1 handler returning `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `429` with `Retry-After` when the sliding window is exceeded). Implement `cli.py` using `argparse` with `sync`, `status`, `retry-dead-letter`, and `demo` subcommands. Zero comments.

- [ ] **Step 4: Run full test suite, ruff, and commit**

Run: `.venv/bin/pytest -v && .venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
Expected: All tests PASS, zero ruff lint/format issues.
Commit: `git add batch_sync/mock_server.py batch_sync/cli.py tests/test_cli.py && git commit -m "feat: add local mock rate-limited server and CLI"`

---

### Task 8: Comprehensive `README.md` & Final Verification

**Files:**
- Create: `README.md`

- [ ] **Step 1: Write `README.md`**

Include:
- Project overview & key features
- Architecture diagram (ASCII/Mermaid) and module map
- Installation (`pip install -e ".[dev]"`)
- Quickstart: running `batch-sync demo`
- CLI reference (`sync`, `status`, `retry-dead-letter`, `demo`)
- Python Library usage example (async `BatchSyncEngine`, `SyncConfig`, `HttpxBatchTransport`)
- Rate-limit & retry behavior explanation
- Running tests and linter (`pytest`, `ruff`)

- [ ] **Step 2: Verify zero comments across all Python files, run tests and ruff**

Run:
- `.venv/bin/pytest -v`
- `.venv/bin/ruff check batch_sync tests && .venv/bin/ruff format --check batch_sync tests`
- Verify no `#` comments or docstrings exist in `batch_sync/` or `tests/`.

- [ ] **Step 3: Commit `README.md`**

```bash
git add README.md
git commit -m "docs: add comprehensive README.md"
```
