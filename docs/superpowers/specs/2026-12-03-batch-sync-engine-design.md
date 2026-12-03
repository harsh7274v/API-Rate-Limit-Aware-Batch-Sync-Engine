# API-Rate-Limit-Aware Batch Sync Engine — Design Document

## Intent & Why

Modern third-party APIs enforce strict rate limits (requests per second, burst quotas, sliding windows, and dynamic `429 Too Many Requests` backpressure). Naive batch sync scripts either hammer the API until throttled, lose progress on crashes, or waste throughput by sleeping with static delays.

This project provides a reusable, production-grade **Python** batch synchronization engine that:
- Maximizes safe throughput by adapting dynamically to API rate-limit headers (`Retry-After`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`).
- Persists batch and record checkpoints in SQLite so interrupted syncs resume idempotently without duplicating work.
- Exposes both a clean async Python library API and a CLI with a built-in local mock rate-limited server/simulation for immediate verification.

## Goals, Non-Goals, and Anti-Goals

### Goals
- **Adaptive Rate Limiting:** Proactive token-bucket pacing combined with reactive header parsing (`Retry-After`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`) and exponential backoff with jitter on `429` and transient `5xx` responses.
- **Batching & Concurrency Control:** Configurable batch sizes, max in-flight concurrency, and clean async backpressure.
- **Resumable Checkpointing:** SQLite-backed run, batch, and item state (`pending`, `succeeded`, `failed`, `dead_letter`) for crash recovery and idempotent retries.
- **Library + CLI + Demo:** Clean Python package (`batch_sync`) installable via `pyproject.toml`, a CLI entrypoint (`batch-sync`), and a self-contained mock rate-limited API demo.
- **Zero-Comment Clean Code & Formatting:** Strictly zero comments in source/test code, formatted and linted cleanly (e.g. `ruff` / PEP 8, full type annotations).
- **Comprehensive `README.md`:** Clear architecture overview, installation, CLI & library usage examples, configuration reference, and test instructions.

### Non-Goals
- Multi-node distributed coordination (Redis/Celery/Kafka).
- Full ORM or external database servers (PostgreSQL/MySQL).
- OAuth2/SSO login flows (generic header/bearer token injection is sufficient).

### Anti-Goals
- Dropping or silently skipping failed records without recording them in a dead-letter/failure state.
- Blocking the event loop with synchronous `time.sleep` calls.
- Any inline or block comments in `.py` files (per explicit user constraint).

## Constraints

- **Language & Runtime:** Python 3.9+ (compatible with Python 3.9.6).
- **Code Style:** Zero comments anywhere in Python code (`#` comments or unused docstrings-as-comments; keep code self-documenting with clear names and type hints). Properly formatted and linted (`ruff format` / `ruff check` or equivalent PEP 8 compliance).
- **Dependencies:** Minimal, standard ecosystem libraries (`httpx`, `aiosqlite`, `click` or `typer`—or `argparse` if keeping deps minimal; `httpx` + `aiosqlite` + `pydantic` or `dataclasses`).
- **Documentation:** A thorough, accurate `README.md` at the repo root.

## Approaches Considered

1. **Asyncio Engine + Pluggable Core (Selected)**
   - **Design:** `asyncio` + `httpx.AsyncClient` with an adaptive rate limiter (token bucket + response header feedback), SQLite checkpoint store (`aiosqlite` or `sqlite3`), and a CLI + local mock server.
   - **Trade-offs:** Non-blocking waits during rate-limit windows and high concurrency with zero external infra. Slightly more async plumbing, kept clean via small focused modules.
   - **Why selected:** Rate-limit-aware batching spends most of its time waiting on I/O and cooldown windows; `asyncio` handles this naturally and deterministically.

2. **Thread-Pool Sync Engine (`requests` + `ThreadPoolExecutor`)**
   - **Trade-offs:** Simpler synchronous call stack, but threads block during `Retry-After` sleeps and graceful cancellation is harder. Rejected.

3. **Distributed Worker Service (FastAPI + Redis + Celery)**
   - **Trade-offs:** Multi-node horizontal scaling, but requires Redis and broker setup just to run locally. Rejected as overkill.

## Architecture & Core Components

```
batch_sync/
  __init__.py
  config.py          # SyncConfig, RateLimitConfig, RetryConfig dataclasses
  models.py          # SyncItem, BatchResult, SyncRunStats, ItemStatus
  rate_limiter.py    # AdaptiveRateLimiter (token bucket + header feedback + cooldown)
  retry.py           # Exponential backoff with jitter & Retry-After parsing
  checkpoint.py      # SQLiteCheckpointStore (runs, items, dead-letter tracking)
  client.py          # BatchTransport protocol + HttpxBatchTransport
  engine.py          # BatchSyncEngine (orchestrates batching, concurrency, retries, checkpoints)
  mock_server.py     # Local asyncio/HTTP mock rate-limited server for demo & integration tests
  cli.py             # CLI entrypoint (`sync`, `status`, `retry-dead-letter`, `demo`)
tests/
  test_rate_limiter.py
  test_retry.py
  test_checkpoint.py
  test_engine.py
  test_cli.py
pyproject.toml
README.md
```

### Key Behaviors
- **AdaptiveRateLimiter:**
  - Enforces baseline `requests_per_second` and `burst_capacity` via a token bucket.
  - Exposes `acquire()` (async wait for token + any active global cooldown) and `update_from_headers(headers, status_code)`.
  - When `429` is received, sets a global cooldown until `Retry-After` (seconds or HTTP-date) or `X-RateLimit-Reset`, pausing all concurrent workers cleanly.
  - When `X-RateLimit-Remaining == 0` on a `2xx` response, proactively pauses until `X-RateLimit-Reset`.
- **BatchSyncEngine:**
  - Accepts an iterable of items (or reads JSON/JSONL input in CLI).
  - Registers/resumes a `run_id` in `SQLiteCheckpointStore`; skips items already marked `succeeded`.
  - Chunks pending items into `batch_size` groups, bounded by `max_concurrency` (`asyncio.Semaphore`).
  - Dispatches each batch through `AdaptiveRateLimiter` and `BatchTransport`.
  - Supports both atomic batch responses and partial per-item outcomes (`BatchResult` maps `succeeded_ids` and `failed_items`, so only failed items in a partially successful batch are retried).
  - Separates rate-limit retries (`max_rate_limit_retries`, default `10` for `429`) from transient error retries (`max_error_retries`, default `3` for `5xx`/network errors) so rate-limited batches back off without prematurely exhausting error budgets.
  - Marks permanently failed items as `dead_letter` with the last error message and status code.
  - Returns `SyncRunStats` (total, succeeded, failed, dead_letter, retries, elapsed_seconds).
- **HttpxBatchTransport & BatchTransport:**
  - `BatchTransport` defines the async protocol for sending a batch and returning `BatchResult`.
  - `HttpxBatchTransport` provides a default JSON contract (`{"items": [...]}`) with optional request-serializer and response-parser hooks plus optional `Idempotency-Key` header injection for third-party APIs.

## What's Left to the Builder

- Exact SQLite schema details and indexing in `checkpoint.py`.
- Exact CLI flag names and rich/plain console output formatting.
- Packaging details in `pyproject.toml` (using `hatchling` or `setuptools`) and setting up `.venv` with `pytest` and `ruff` for verification.
