from batch_sync.config import SyncConfig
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
