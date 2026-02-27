"""SQLite-backed control plane storage for agents and call records."""

from __future__ import annotations

import asyncio
import json
import pathlib
import sqlite3
from typing import Any


class ControlStore:
    """Persist and fetch agent/call records for API endpoints."""

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._lock = asyncio.Lock()
        path = pathlib.Path(db_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS agents (
                    agent_id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    system_prompt TEXT NOT NULL,
                    welcome_message TEXT NOT NULL,
                    llm_json TEXT NOT NULL,
                    tts_json TEXT NOT NULL,
                    stt_json TEXT NOT NULL,
                    call_config_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS calls (
                    call_id TEXT PRIMARY KEY,
                    agent_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    campaign_id TEXT,
                    phone_number TEXT NOT NULL,
                    from_number TEXT NOT NULL,
                    status TEXT NOT NULL,
                    duration INTEGER NOT NULL DEFAULT 0,
                    transcript TEXT NOT NULL DEFAULT '',
                    recording_url TEXT,
                    sentiment TEXT,
                    cost REAL NOT NULL DEFAULT 0,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.commit()

    async def upsert_agent(self, payload: dict[str, Any], status: str) -> None:
        """Create or replace full agent configuration."""

        async with self._lock:
            await asyncio.to_thread(self._upsert_agent_sync, payload, status)

    def _upsert_agent_sync(self, payload: dict[str, Any], status: str) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO agents (
                    agent_id, tenant_id, name, system_prompt, welcome_message,
                    llm_json, tts_json, stt_json, call_config_json, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(agent_id) DO UPDATE SET
                    tenant_id=excluded.tenant_id,
                    name=excluded.name,
                    system_prompt=excluded.system_prompt,
                    welcome_message=excluded.welcome_message,
                    llm_json=excluded.llm_json,
                    tts_json=excluded.tts_json,
                    stt_json=excluded.stt_json,
                    call_config_json=excluded.call_config_json,
                    status=excluded.status,
                    updated_at=CURRENT_TIMESTAMP
                """,
                (
                    payload["agent_id"],
                    payload["tenant_id"],
                    payload["name"],
                    payload["system_prompt"],
                    payload["welcome_message"],
                    json.dumps(payload["llm"]),
                    json.dumps(payload["tts"]),
                    json.dumps(payload["stt"]),
                    json.dumps(payload["call_config"]),
                    status,
                ),
            )
            conn.commit()

    async def get_agent(self, agent_id: str) -> dict[str, Any] | None:
        """Return full agent config if found."""

        async with self._lock:
            return await asyncio.to_thread(self._get_agent_sync, agent_id)

    def _get_agent_sync(self, agent_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT agent_id, tenant_id, name, system_prompt, welcome_message,
                       llm_json, tts_json, stt_json, call_config_json, status
                FROM agents WHERE agent_id = ?
                """,
                (agent_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "agent_id": row["agent_id"],
            "tenant_id": row["tenant_id"],
            "name": row["name"],
            "system_prompt": row["system_prompt"],
            "welcome_message": row["welcome_message"],
            "llm": json.loads(row["llm_json"]),
            "tts": json.loads(row["tts_json"]),
            "stt": json.loads(row["stt_json"]),
            "call_config": json.loads(row["call_config_json"]),
            "status": row["status"],
        }

    async def delete_agent(self, agent_id: str) -> bool:
        """Delete agent and return whether it existed."""

        async with self._lock:
            return await asyncio.to_thread(self._delete_agent_sync, agent_id)

    def _delete_agent_sync(self, agent_id: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM agents WHERE agent_id = ?", (agent_id,))
            conn.commit()
            return cur.rowcount > 0

    async def create_call(self, payload: dict[str, Any], call_id: str) -> None:
        """Persist newly initiated outbound call."""

        async with self._lock:
            await asyncio.to_thread(self._create_call_sync, payload, call_id)

    def _create_call_sync(self, payload: dict[str, Any], call_id: str) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO calls (
                    call_id, agent_id, tenant_id, campaign_id,
                    phone_number, from_number, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    call_id,
                    payload["agent_id"],
                    payload["tenant_id"],
                    payload.get("campaign_id"),
                    payload["phone_number"],
                    payload["from_number"],
                    "initiated",
                ),
            )
            conn.commit()

    async def get_call(self, call_id: str) -> dict[str, Any] | None:
        """Return full call record if found."""

        async with self._lock:
            return await asyncio.to_thread(self._get_call_sync, call_id)

    def _get_call_sync(self, call_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT call_id, agent_id, tenant_id, campaign_id, phone_number,
                       from_number, status, duration, transcript, recording_url,
                       sentiment, cost, created_at
                FROM calls
                WHERE call_id = ?
                """,
                (call_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "call_id": row["call_id"],
            "agent_id": row["agent_id"],
            "tenant_id": row["tenant_id"],
            "campaign_id": row["campaign_id"],
            "phone_number": row["phone_number"],
            "from_number": row["from_number"],
            "status": row["status"],
            "duration": int(row["duration"]),
            "transcript": row["transcript"],
            "recording_url": row["recording_url"],
            "sentiment": row["sentiment"],
            "cost": float(row["cost"]),
            "created_at": row["created_at"],
        }

    async def update_call(
        self,
        call_id: str,
        *,
        status: str | None = None,
        duration: int | None = None,
        transcript: str | None = None,
        recording_url: str | None = None,
        sentiment: str | None = None,
        cost: float | None = None,
    ) -> None:
        """Update mutable call fields."""

        async with self._lock:
            await asyncio.to_thread(
                self._update_call_sync,
                call_id,
                status,
                duration,
                transcript,
                recording_url,
                sentiment,
                cost,
            )

    def _update_call_sync(
        self,
        call_id: str,
        status: str | None,
        duration: int | None,
        transcript: str | None,
        recording_url: str | None,
        sentiment: str | None,
        cost: float | None,
    ) -> None:
        updates: list[str] = []
        values: list[Any] = []
        if status is not None:
            updates.append("status = ?")
            values.append(status)
        if duration is not None:
            updates.append("duration = ?")
            values.append(duration)
        if transcript is not None:
            updates.append("transcript = ?")
            values.append(transcript)
        if recording_url is not None:
            updates.append("recording_url = ?")
            values.append(recording_url)
        if sentiment is not None:
            updates.append("sentiment = ?")
            values.append(sentiment)
        if cost is not None:
            updates.append("cost = ?")
            values.append(cost)

        if not updates:
            return

        values.append(call_id)
        with self._connect() as conn:
            conn.execute(f"UPDATE calls SET {', '.join(updates)} WHERE call_id = ?", values)
            conn.commit()
