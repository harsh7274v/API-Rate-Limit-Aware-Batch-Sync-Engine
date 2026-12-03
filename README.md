# API-Rate-Limit-Aware Batch Sync Engine

An `asyncio`-powered Python batch synchronization engine that dynamically adapts to third-party API rate limits, persists item checkpoints in SQLite for crash-safe resumability, and handles partial batch failures without duplicating succeeded records.

## Key Features

- **Adaptive Rate Limiting:** Token-bucket pacing (`requests_per_second`, `burst_capacity`) combined with reactive `Retry-After` (numeric seconds and RFC 7231 HTTP-date) and `X-RateLimit-Remaining` / `X-RateLimit-Reset` header handling. Global cooldowns merge cleanly across concurrent workers.
- **Separate Retry Budgets:** Distinguishes `429 Too Many Requests` rate-limit retries (`max_rate_limit_retries`) from transient `5xx`/network error retries (`max_error_retries`) with exponential backoff and jitter.
- **Partial Batch Outcomes:** Supports both atomic `2xx`/`4xx`/`5xx` responses and partial `207` per-item results (`succeeded` / `failed`), retrying only failed retryable items.
- **SQLite Checkpointing & Dead-Letter Queue:** Tracks every item (`pending`, `succeeded`, `failed`, `dead_letter`) in SQLite (WAL mode) so interrupted runs resume idempotently and permanently failed records can be inspected or requeued.
- **Library + CLI + Built-in Demo:** Usable as an async Python library (`batch_sync`) or via the `batch-sync` CLI, including a local `MockRateLimitedServer` for end-to-end testing.

## Architecture

```
batch_sync/
  __init__.py        Public package exports
  config.py          SyncConfig, RateLimitConfig, RetryConfig dataclasses
  models.py          SyncItem, ItemFailure, BatchResult, SyncRunStats, ItemStatus
  retry.py           Retry-After / X-RateLimit-Reset parsing and jittered backoff
  rate_limiter.py    AdaptiveRateLimiter (token bucket + global cooldowns)
  checkpoint.py      SQLiteCheckpointStore (runs, items, dead-letter queue)
  client.py          BatchTransport protocol and HttpxBatchTransport
  engine.py          BatchSyncEngine orchestrator
  mock_server.py     Local asyncio HTTP/1.1 rate-limited mock server
  cli.py             CLI entrypoint (sync, status, retry-dead-letter, demo)
```

## Installation

Requires Python 3.9+.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Quickstart (Built-in Demo)

Run the built-in local rate-limited simulation:

```bash
python -m batch_sync.cli demo --count 20 --batch-size 5 --concurrency 3 --limit-per-window 2 --window-seconds 0.2
```

Check the run summary in SQLite:

```bash
python -m batch_sync.cli status --run-id demo-run --db sync_checkpoints.db
```

## CLI Reference

- `sync`: Sync items from a JSON array or JSONL file (`{"item_id": "...", "payload": {...}}`) to an HTTP endpoint.
  ```bash
  python -m batch_sync.cli sync \
    --endpoint https://api.example.com/v1/batch \
    --input items.jsonl \
    --run-id nightly-2026-12-03 \
    --batch-size 50 \
    --concurrency 4 \
    --rps 5.0 \
    --burst 10 \
    --header "Authorization=Bearer YOUR_TOKEN" \
    --db sync_checkpoints.db
  ```
- `status`: Print counts (`total`, `pending`, `succeeded`, `failed`, `dead_letter`) for a `--run-id`.
- `retry-dead-letter`: Requeue all `dead_letter` items for a `--run-id` back to `pending` so the next `sync` picks them up.
- `demo`: Spin up `MockRateLimitedServer` locally and run a full rate-limited batch sync against it.

## Python Library Usage

```python
import asyncio
from batch_sync import (
    BatchSyncEngine,
    HttpxBatchTransport,
    RateLimitConfig,
    RetryConfig,
    SyncConfig,
    SyncItem,
)


async def run() -> None:
    config = SyncConfig(
        batch_size=50,
        max_concurrency=4,
        checkpoint_db_path="sync_checkpoints.db",
        rate_limit=RateLimitConfig(requests_per_second=5.0, burst_capacity=10),
        retry=RetryConfig(max_rate_limit_retries=10, max_error_retries=3),
    )
    items = [SyncItem(item_id=str(i), payload={"value": i}) for i in range(100)]
    transport = HttpxBatchTransport(
        endpoint_url="https://api.example.com/v1/batch",
        headers={"Authorization": "Bearer YOUR_TOKEN"},
    )
    try:
        engine = BatchSyncEngine(config, transport)
        stats = await engine.sync(items, run_id="my-sync-run")
        print(stats)
    finally:
        await transport.close()


asyncio.run(run())
```

Custom transports can implement the `BatchTransport` protocol (`send_batch(items, idempotency_key=None) -> BatchResult`), or pass custom `payload_builder` and `response_parser` callables to `HttpxBatchTransport`.

## Testing & Code Quality

Run the test suite and `ruff` linter/formatter checks:

```bash
pytest -v
ruff check batch_sync tests
ruff format --check batch_sync tests
```
