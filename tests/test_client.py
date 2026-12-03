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
