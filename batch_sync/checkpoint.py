from __future__ import annotations

import json
import time
from collections.abc import Sequence

import aiosqlite

from batch_sync.models import ItemStatus, SyncItem


class SQLiteCheckpointStore:
    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def initialize(self) -> None:
        if self._conn is not None:
            return
        self._conn = await aiosqlite.connect(self._db_path)
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_runs (
                run_id TEXT PRIMARY KEY,
                created_at REAL NOT NULL
            )
            """
        )
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_items (
                run_id TEXT NOT NULL,
                item_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                error TEXT,
                status_code INTEGER,
                updated_at REAL NOT NULL,
                PRIMARY KEY (run_id, item_id)
            )
            """
        )
        await self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sync_items_status ON sync_items (run_id, status)"
        )
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    def _require_conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("SQLiteCheckpointStore is not initialized")
        return self._conn

    async def register_run(self, run_id: str, items: Sequence[SyncItem]) -> None:
        conn = self._require_conn()
        now = time.time()
        await conn.execute(
            "INSERT OR IGNORE INTO sync_runs (run_id, created_at) VALUES (?, ?)",
            (run_id, now),
        )
        rows = [
            (
                run_id,
                item.item_id,
                json.dumps(item.payload),
                ItemStatus.PENDING.value,
                None,
                None,
                now,
            )
            for item in items
        ]
        await conn.executemany(
            """
            INSERT OR IGNORE INTO sync_items (
                run_id, item_id, payload, status, error, status_code, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        await conn.commit()

    async def get_pending_items(self, run_id: str) -> list[SyncItem]:
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT item_id, payload FROM sync_items
            WHERE run_id = ? AND status IN (?, ?)
            ORDER BY rowid ASC
            """,
            (run_id, ItemStatus.PENDING.value, ItemStatus.FAILED.value),
        )
        rows = await cursor.fetchall()
        return [SyncItem(item_id=row[0], payload=json.loads(row[1])) for row in rows]

    async def mark_succeeded(self, run_id: str, item_ids: Sequence[str]) -> None:
        if not item_ids:
            return
        conn = self._require_conn()
        now = time.time()
        await conn.executemany(
            """
            UPDATE sync_items
            SET status = ?, error = NULL, status_code = NULL, updated_at = ?
            WHERE run_id = ? AND item_id = ?
            """,
            [(ItemStatus.SUCCEEDED.value, now, run_id, item_id) for item_id in item_ids],
        )
        await conn.commit()

    async def mark_failed(
        self,
        run_id: str,
        item_id: str,
        error: str,
        status_code: int | None,
        dead_letter: bool,
    ) -> None:
        conn = self._require_conn()
        status = ItemStatus.DEAD_LETTER.value if dead_letter else ItemStatus.FAILED.value
        await conn.execute(
            """
            UPDATE sync_items
            SET status = ?, error = ?, status_code = ?, updated_at = ?
            WHERE run_id = ? AND item_id = ?
            """,
            (status, error, status_code, time.time(), run_id, item_id),
        )
        await conn.commit()

    async def get_run_summary(self, run_id: str) -> dict[str, int]:
        conn = self._require_conn()
        cursor = await conn.execute(
            "SELECT status, COUNT(*) FROM sync_items WHERE run_id = ? GROUP BY status",
            (run_id,),
        )
        rows = await cursor.fetchall()
        counts = {
            "total": 0,
            ItemStatus.PENDING.value: 0,
            ItemStatus.SUCCEEDED.value: 0,
            ItemStatus.FAILED.value: 0,
            ItemStatus.DEAD_LETTER.value: 0,
        }
        for status, count in rows:
            counts[status] = count
            counts["total"] += count
        return counts

    async def get_dead_letter_items(self, run_id: str) -> list[SyncItem]:
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT item_id, payload FROM sync_items
            WHERE run_id = ? AND status = ?
            ORDER BY rowid ASC
            """,
            (run_id, ItemStatus.DEAD_LETTER.value),
        )
        rows = await cursor.fetchall()
        return [SyncItem(item_id=row[0], payload=json.loads(row[1])) for row in rows]

    async def requeue_dead_letter(self, run_id: str) -> int:
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            UPDATE sync_items
            SET status = ?, updated_at = ?
            WHERE run_id = ? AND status = ?
            """,
            (ItemStatus.PENDING.value, time.time(), run_id, ItemStatus.DEAD_LETTER.value),
        )
        await conn.commit()
        return cursor.rowcount
