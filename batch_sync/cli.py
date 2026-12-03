from __future__ import annotations

import argparse
import asyncio
import json
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path

from batch_sync.checkpoint import SQLiteCheckpointStore
from batch_sync.client import HttpxBatchTransport
from batch_sync.config import RateLimitConfig, RetryConfig, SyncConfig
from batch_sync.engine import BatchSyncEngine
from batch_sync.mock_server import MockRateLimitedServer
from batch_sync.models import SyncItem


def _load_items(path: Path) -> list[SyncItem]:
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    if text.startswith("["):
        raw_items = json.loads(text)
    else:
        raw_items = [json.loads(line) for line in text.splitlines() if line.strip()]
    return [
        SyncItem(item_id=str(entry["item_id"]), payload=dict(entry.get("payload", {})))
        for entry in raw_items
    ]


def _parse_headers(raw_headers: Sequence[str]) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for entry in raw_headers:
        if "=" in entry:
            key, value = entry.split("=", 1)
            parsed[key.strip()] = value.strip()
    return parsed


async def _run_sync(args: argparse.Namespace) -> int:
    items = _load_items(Path(args.input))
    config = SyncConfig(
        batch_size=args.batch_size,
        max_concurrency=args.concurrency,
        checkpoint_db_path=args.db,
        rate_limit=RateLimitConfig(requests_per_second=args.rps, burst_capacity=args.burst),
        retry=RetryConfig(
            max_rate_limit_retries=args.max_rate_limit_retries,
            max_error_retries=args.max_error_retries,
        ),
    )
    headers = _parse_headers(args.header)
    transport = HttpxBatchTransport(args.endpoint, headers=headers)
    try:
        engine = BatchSyncEngine(config, transport)
        stats = await engine.sync(items, run_id=args.run_id)
    finally:
        await transport.close()
    print(json.dumps(asdict(stats), indent=2))
    return 0 if stats.dead_letter == 0 else 1


async def _run_status(args: argparse.Namespace) -> int:
    store = SQLiteCheckpointStore(args.db)
    await store.initialize()
    try:
        summary = await store.get_run_summary(args.run_id)
    finally:
        await store.close()
    print(json.dumps({"run_id": args.run_id, **summary}, indent=2))
    return 0


async def _run_requeue(args: argparse.Namespace) -> int:
    store = SQLiteCheckpointStore(args.db)
    await store.initialize()
    try:
        requeued = await store.requeue_dead_letter(args.run_id)
    finally:
        await store.close()
    print(json.dumps({"run_id": args.run_id, "requeued": requeued}, indent=2))
    return 0


async def _run_demo(args: argparse.Namespace) -> int:
    server = MockRateLimitedServer(
        limit_per_window=args.limit_per_window,
        window_seconds=args.window_seconds,
        failure_rate=args.failure_rate,
    )
    base_url = await server.start()
    try:
        config = SyncConfig(
            batch_size=args.batch_size,
            max_concurrency=args.concurrency,
            checkpoint_db_path=args.db,
            rate_limit=RateLimitConfig(requests_per_second=args.rps, burst_capacity=args.burst),
            retry=RetryConfig(
                max_rate_limit_retries=10,
                max_error_retries=5,
                base_delay_seconds=0.05,
                max_delay_seconds=1.0,
            ),
        )
        items = [SyncItem(item_id=str(i), payload={"index": i}) for i in range(args.count)]
        transport = HttpxBatchTransport(f"{base_url}/batch")
        try:
            engine = BatchSyncEngine(config, transport)
            stats = await engine.sync(items, run_id=args.run_id)
        finally:
            await transport.close()
    finally:
        await server.stop()
    print(json.dumps(asdict(stats), indent=2))
    return 0 if stats.dead_letter == 0 else 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="batch-sync")
    subparsers = parser.add_subparsers(dest="command", required=True)

    sync_cmd = subparsers.add_parser("sync")
    sync_cmd.add_argument("--endpoint", required=True)
    sync_cmd.add_argument("--input", required=True)
    sync_cmd.add_argument("--run-id", default=None)
    sync_cmd.add_argument("--batch-size", type=int, default=50)
    sync_cmd.add_argument("--concurrency", type=int, default=4)
    sync_cmd.add_argument("--rps", type=float, default=5.0)
    sync_cmd.add_argument("--burst", type=int, default=10)
    sync_cmd.add_argument("--max-rate-limit-retries", type=int, default=10)
    sync_cmd.add_argument("--max-error-retries", type=int, default=3)
    sync_cmd.add_argument("--db", default="sync_checkpoints.db")
    sync_cmd.add_argument("--header", action="append", default=[])

    status_cmd = subparsers.add_parser("status")
    status_cmd.add_argument("--run-id", required=True)
    status_cmd.add_argument("--db", default="sync_checkpoints.db")

    requeue_cmd = subparsers.add_parser("retry-dead-letter")
    requeue_cmd.add_argument("--run-id", required=True)
    requeue_cmd.add_argument("--db", default="sync_checkpoints.db")

    demo_cmd = subparsers.add_parser("demo")
    demo_cmd.add_argument("--count", type=int, default=20)
    demo_cmd.add_argument("--batch-size", type=int, default=5)
    demo_cmd.add_argument("--concurrency", type=int, default=3)
    demo_cmd.add_argument("--rps", type=float, default=10.0)
    demo_cmd.add_argument("--burst", type=int, default=5)
    demo_cmd.add_argument("--limit-per-window", type=int, default=2)
    demo_cmd.add_argument("--window-seconds", type=float, default=0.2)
    demo_cmd.add_argument("--failure-rate", type=float, default=0.0)
    demo_cmd.add_argument("--run-id", default="demo-run")
    demo_cmd.add_argument("--db", default="sync_checkpoints.db")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "sync":
        return asyncio.run(_run_sync(args))
    if args.command == "status":
        return asyncio.run(_run_status(args))
    if args.command == "retry-dead-letter":
        return asyncio.run(_run_requeue(args))
    if args.command == "demo":
        return asyncio.run(_run_demo(args))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
