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
