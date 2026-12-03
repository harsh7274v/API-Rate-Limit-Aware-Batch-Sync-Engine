import pytest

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
