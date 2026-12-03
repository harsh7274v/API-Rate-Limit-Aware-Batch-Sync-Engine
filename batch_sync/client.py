from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, Protocol
from urllib.parse import urlparse

import httpx

from batch_sync.models import BatchResult, ItemFailure, SyncItem


def _is_local_url(url: str) -> bool:
    host = urlparse(url).hostname
    return host in {"127.0.0.1", "localhost", "::1"}


class BatchTransport(Protocol):
    async def send_batch(
        self,
        items: Sequence[SyncItem],
        idempotency_key: str | None = None,
    ) -> BatchResult: ...


def _default_payload_builder(items: Sequence[SyncItem]) -> dict[str, Any]:
    return {"items": [{"item_id": item.item_id, "payload": item.payload} for item in items]}


def _default_response_parser(
    items: Sequence[SyncItem],
    response: httpx.Response,
) -> BatchResult:
    headers = dict(response.headers)
    status = response.status_code

    if 200 <= status < 300:
        try:
            body = response.json()
        except ValueError:
            body = {}
        if isinstance(body, dict) and ("succeeded" in body or "failed" in body):
            succeeded_ids = [str(item_id) for item_id in body.get("succeeded", [])]
            failed_items: list[ItemFailure] = []
            for entry in body.get("failed", []):
                failed_items.append(
                    ItemFailure(
                        item_id=str(entry["item_id"]),
                        error=str(entry.get("error", f"HTTP {status}")),
                        status_code=entry.get("status_code", status),
                        retryable=bool(entry.get("retryable", True)),
                    )
                )
            return BatchResult(
                succeeded_ids=succeeded_ids,
                failed_items=failed_items,
                status_code=status,
                headers=headers,
            )
        return BatchResult(
            succeeded_ids=[item.item_id for item in items],
            failed_items=[],
            status_code=status,
            headers=headers,
        )

    retryable = status == 429 or status >= 500
    error_text = f"HTTP {status}: {response.text[:200]}"
    return BatchResult(
        succeeded_ids=[],
        failed_items=[
            ItemFailure(
                item_id=item.item_id,
                error=error_text,
                status_code=status,
                retryable=retryable,
            )
            for item in items
        ],
        status_code=status,
        headers=headers,
    )


class HttpxBatchTransport:
    def __init__(
        self,
        endpoint_url: str,
        headers: dict[str, str] | None = None,
        timeout_seconds: float = 30.0,
        client: httpx.AsyncClient | None = None,
        payload_builder: Callable[[Sequence[SyncItem]], Any] | None = None,
        response_parser: Callable[[Sequence[SyncItem], httpx.Response], BatchResult] | None = None,
    ) -> None:
        self._endpoint_url = endpoint_url
        self._headers = dict(headers) if headers else {}
        self._timeout_seconds = timeout_seconds
        self._client = client
        self._owns_client = client is None
        self._payload_builder = payload_builder or _default_payload_builder
        self._response_parser = response_parser or _default_response_parser

    async def close(self) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None

    async def send_batch(
        self,
        items: Sequence[SyncItem],
        idempotency_key: str | None = None,
    ) -> BatchResult:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self._timeout_seconds,
                trust_env=not _is_local_url(self._endpoint_url),
            )

        request_headers = dict(self._headers)
        if idempotency_key is not None:
            request_headers["Idempotency-Key"] = idempotency_key

        payload = self._payload_builder(items)
        response = await self._client.post(
            self._endpoint_url,
            json=payload,
            headers=request_headers,
        )
        return self._response_parser(items, response)
