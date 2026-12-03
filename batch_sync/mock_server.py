from __future__ import annotations

import asyncio
import json
import random
import time
from collections import deque


class MockRateLimitedServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        limit_per_window: int = 5,
        window_seconds: float = 1.0,
        failure_rate: float = 0.0,
    ) -> None:
        self._host = host
        self._port = port
        self._limit_per_window = limit_per_window
        self._window_seconds = window_seconds
        self._failure_rate = failure_rate
        self._timestamps: deque[float] = deque()
        self._server: asyncio.AbstractServer | None = None
        self._rng = random.Random(42)

    async def start(self) -> str:
        self._server = await asyncio.start_server(
            self._handle_client,
            self._host,
            self._port,
        )
        sockets = self._server.sockets
        actual_port = sockets[0].getsockname()[1] if sockets else self._port
        return f"http://{self._host}:{actual_port}"

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request_line = await reader.readline()
            if not request_line:
                return
            content_length = 0
            while True:
                header_line = await reader.readline()
                if not header_line or header_line in (b"\r\n", b"\n"):
                    break
                decoded = header_line.decode("latin-1").strip()
                if ":" in decoded:
                    key, val = decoded.split(":", 1)
                    if key.strip().lower() == "content-length":
                        content_length = int(val.strip())

            raw_body = await reader.readexactly(content_length) if content_length > 0 else b"{}"
            status_code, reason, headers, payload = self._process_request(raw_body)
            body_bytes = json.dumps(payload).encode("utf-8")

            response_lines = [f"HTTP/1.1 {status_code} {reason}"]
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(body_bytes))
            headers["Connection"] = "close"
            for key, val in headers.items():
                response_lines.append(f"{key}: {val}")
            head = ("\r\n".join(response_lines) + "\r\n\r\n").encode("latin-1")

            writer.write(head + body_bytes)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    def _process_request(
        self,
        raw_body: bytes,
    ) -> tuple[int, str, dict[str, str], dict[str, object]]:
        now = time.monotonic()
        cutoff = now - self._window_seconds
        while self._timestamps and self._timestamps[0] <= cutoff:
            self._timestamps.popleft()

        if len(self._timestamps) >= self._limit_per_window:
            retry_after = max(0.05, self._timestamps[0] + self._window_seconds - now)
            return (
                429,
                "Too Many Requests",
                {
                    "Retry-After": f"{retry_after:.2f}",
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Reset": f"{retry_after:.2f}",
                },
                {"error": "rate limit exceeded"},
            )

        self._timestamps.append(now)
        remaining = max(0, self._limit_per_window - len(self._timestamps))
        reset_in = self._window_seconds

        if self._failure_rate > 0.0 and self._rng.random() < self._failure_rate:
            return (
                503,
                "Service Unavailable",
                {
                    "X-RateLimit-Remaining": str(remaining),
                    "X-RateLimit-Reset": f"{reset_in:.2f}",
                },
                {"error": "transient server error"},
            )

        data = json.loads(raw_body.decode("utf-8"))
        items = data.get("items", [])
        succeeded = [str(item["item_id"]) for item in items]
        return (
            200,
            "OK",
            {
                "X-RateLimit-Remaining": str(remaining),
                "X-RateLimit-Reset": f"{reset_in:.2f}",
            },
            {"succeeded": succeeded, "failed": []},
        )
