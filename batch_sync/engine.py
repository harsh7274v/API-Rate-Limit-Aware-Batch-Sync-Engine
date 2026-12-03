from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Iterable, Sequence

from batch_sync.checkpoint import SQLiteCheckpointStore
from batch_sync.client import BatchTransport
from batch_sync.config import SyncConfig
from batch_sync.models import SyncItem, SyncRunStats
from batch_sync.rate_limiter import AdaptiveRateLimiter
from batch_sync.retry import compute_backoff_delay


def _chunk_items(items: Sequence[SyncItem], batch_size: int) -> list[list[SyncItem]]:
    return [list(items[i : i + batch_size]) for i in range(0, len(items), batch_size)]


class BatchSyncEngine:
    def __init__(
        self,
        config: SyncConfig,
        transport: BatchTransport,
        checkpoint_store: SQLiteCheckpointStore | None = None,
        rate_limiter: AdaptiveRateLimiter | None = None,
    ) -> None:
        self._config = config
        self._transport = transport
        self._owns_store = checkpoint_store is None
        self._store = checkpoint_store or SQLiteCheckpointStore(config.checkpoint_db_path)
        self._limiter = rate_limiter or AdaptiveRateLimiter(config.rate_limit)

    async def sync(
        self,
        items: Iterable[SyncItem],
        run_id: str | None = None,
    ) -> SyncRunStats:
        active_run_id = run_id or uuid.uuid4().hex
        item_list = list(items)
        started = time.monotonic()

        await self._store.initialize()
        try:
            await self._store.register_run(active_run_id, item_list)
            pending = await self._store.get_pending_items(active_run_id)
            batches = _chunk_items(pending, self._config.batch_size)
            semaphore = asyncio.Semaphore(self._config.max_concurrency)

            retries_list = await asyncio.gather(
                *(
                    self._process_batch(active_run_id, idx, batch, semaphore)
                    for idx, batch in enumerate(batches)
                )
            )
            total_retries = sum(retries_list)
            summary = await self._store.get_run_summary(active_run_id)
        finally:
            if self._owns_store:
                await self._store.close()

        return SyncRunStats(
            run_id=active_run_id,
            total=summary["total"],
            succeeded=summary["succeeded"],
            failed=summary["failed"],
            dead_letter=summary["dead_letter"],
            retries=total_retries,
            elapsed_seconds=time.monotonic() - started,
        )

    async def _process_batch(
        self,
        run_id: str,
        batch_index: int,
        initial_items: list[SyncItem],
        semaphore: asyncio.Semaphore,
    ) -> int:
        remaining = list(initial_items)
        rate_limit_retries = 0
        error_retries = 0
        total_retries = 0

        async with semaphore:
            while remaining:
                await self._limiter.acquire()
                idempotency_key = f"{run_id}:b{batch_index}:a{total_retries}"
                try:
                    result = await self._transport.send_batch(
                        remaining,
                        idempotency_key=idempotency_key,
                    )
                except Exception as exc:
                    if error_retries < self._config.retry.max_error_retries:
                        delay = compute_backoff_delay(error_retries, self._config.retry)
                        error_retries += 1
                        total_retries += 1
                        await asyncio.sleep(delay)
                        continue
                    for item in remaining:
                        await self._store.mark_failed(
                            run_id,
                            item.item_id,
                            str(exc),
                            None,
                            dead_letter=True,
                        )
                    return total_retries

                await self._limiter.update_from_headers(result.headers, result.status_code)

                if result.succeeded_ids:
                    await self._store.mark_succeeded(run_id, result.succeeded_ids)

                if not result.failed_items:
                    return total_retries

                failed_by_id = {f.item_id: f for f in result.failed_items}
                next_remaining: list[SyncItem] = []

                for item in remaining:
                    failure = failed_by_id.get(item.item_id)
                    if failure is None:
                        continue
                    if not failure.retryable:
                        await self._store.mark_failed(
                            run_id,
                            item.item_id,
                            failure.error,
                            failure.status_code,
                            dead_letter=True,
                        )
                        continue
                    next_remaining.append(item)

                if not next_remaining:
                    return total_retries

                is_rate_limit = result.status_code == 429 or any(
                    f.status_code == 429 for f in result.failed_items if f.retryable
                )

                if is_rate_limit:
                    if rate_limit_retries >= self._config.retry.max_rate_limit_retries:
                        for item in next_remaining:
                            failure = failed_by_id[item.item_id]
                            await self._store.mark_failed(
                                run_id,
                                item.item_id,
                                failure.error,
                                failure.status_code,
                                dead_letter=True,
                            )
                        return total_retries
                    rate_limit_retries += 1
                    total_retries += 1
                else:
                    if error_retries >= self._config.retry.max_error_retries:
                        for item in next_remaining:
                            failure = failed_by_id[item.item_id]
                            await self._store.mark_failed(
                                run_id,
                                item.item_id,
                                failure.error,
                                failure.status_code,
                                dead_letter=True,
                            )
                        return total_retries
                    delay = compute_backoff_delay(error_retries, self._config.retry)
                    error_retries += 1
                    total_retries += 1
                    await asyncio.sleep(delay)

                remaining = next_remaining

        return total_retries
