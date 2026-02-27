"""SQLite-backed usage metering for multi-tenant reporting."""

from __future__ import annotations

import asyncio
import pathlib
import sqlite3
from dataclasses import dataclass


@dataclass(frozen=True)
class CallUsage:
    """One finalized call usage record."""

    call_id: str
    tenant_id: str
    campaign_id: str
    duration_seconds: float
    input_tokens: int
    output_tokens: int
    estimated_cost_usd: float
    dropped: bool


class UsageStore:
    """Thread-safe async wrapper around SQLite usage tables."""

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._lock = asyncio.Lock()
        path = pathlib.Path(db_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self._db_path)

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS call_usage (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    call_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    campaign_id TEXT NOT NULL,
                    duration_seconds REAL NOT NULL,
                    input_tokens INTEGER NOT NULL,
                    output_tokens INTEGER NOT NULL,
                    estimated_cost_usd REAL NOT NULL,
                    dropped INTEGER NOT NULL,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.commit()

    async def insert_call(self, usage: CallUsage) -> None:
        """Persist one completed/dropped call usage record."""

        async with self._lock:
            await asyncio.to_thread(self._insert_call_sync, usage)

    def _insert_call_sync(self, usage: CallUsage) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO call_usage (
                    call_id, tenant_id, campaign_id, duration_seconds,
                    input_tokens, output_tokens, estimated_cost_usd, dropped
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    usage.call_id,
                    usage.tenant_id,
                    usage.campaign_id,
                    usage.duration_seconds,
                    usage.input_tokens,
                    usage.output_tokens,
                    usage.estimated_cost_usd,
                    1 if usage.dropped else 0,
                ),
            )
            conn.commit()

    async def tenant_summary(self, tenant_id: str, minutes: int = 60) -> dict[str, float]:
        """Return aggregate usage summary for one tenant window."""

        async with self._lock:
            return await asyncio.to_thread(self._tenant_summary_sync, tenant_id, minutes)

    def _tenant_summary_sync(self, tenant_id: str, minutes: int) -> dict[str, float]:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT
                    COUNT(*) as calls,
                    COALESCE(SUM(input_tokens + output_tokens), 0) as total_tokens,
                    COALESCE(SUM(estimated_cost_usd), 0) as total_cost,
                    COALESCE(SUM(dropped), 0) as dropped_calls,
                    COALESCE(AVG(duration_seconds), 0) as avg_duration_seconds
                FROM call_usage
                WHERE tenant_id = ?
                AND created_at >= datetime('now', ?)
                """,
                (tenant_id, f"-{minutes} minutes"),
            ).fetchone()

        return {
            "calls": float(row[0]),
            "total_tokens": float(row[1]),
            "total_cost_usd": float(row[2]),
            "dropped_calls": float(row[3]),
            "avg_duration_seconds": float(row[4]),
        }
