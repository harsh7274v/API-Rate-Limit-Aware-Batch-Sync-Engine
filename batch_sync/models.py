from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ItemStatus(str, Enum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"


@dataclass(frozen=True)
class SyncItem:
    item_id: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class ItemFailure:
    item_id: str
    error: str
    status_code: int | None = None
    retryable: bool = True


@dataclass(frozen=True)
class BatchResult:
    succeeded_ids: list[str] = field(default_factory=list)
    failed_items: list[ItemFailure] = field(default_factory=list)
    status_code: int = 200
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SyncRunStats:
    run_id: str
    total: int
    succeeded: int
    failed: int
    dead_letter: int
    retries: int
    elapsed_seconds: float
