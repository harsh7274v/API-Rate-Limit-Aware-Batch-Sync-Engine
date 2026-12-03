import json

import pytest

from batch_sync.cli import main
from batch_sync.client import HttpxBatchTransport
from batch_sync.config import RateLimitConfig, RetryConfig, SyncConfig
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
        try:
            engine = BatchSyncEngine(cfg, transport)
            stats = await engine.sync(items, run_id="e2e-run")
        finally:
            await transport.close()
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
