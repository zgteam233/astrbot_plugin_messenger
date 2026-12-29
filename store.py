"""SQLite 持久化：消息去重、用户昵称缓存、群名缓存。"""

from __future__ import annotations

import time
from pathlib import Path

import aiosqlite

SEEN_TTL_SECONDS = 7 * 24 * 3600


class MessageStore:
    def __init__(self, path: Path):
        self._path = path
        self._conn: aiosqlite.Connection | None = None

    async def init(self) -> None:
        if self._conn is not None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self._path)
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS seen (
                msg_id     TEXT PRIMARY KEY,
                created_at REAL NOT NULL
            )
            """
        )
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id    TEXT PRIMARY KEY,
                name       TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS threads (
                thread_id  TEXT PRIMARY KEY,
                name       TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("MessageStore 尚未 init()")
        return self._conn

    async def mark_seen(self, msg_id: str) -> bool:
        """首次见到返回 True；重复返回 False。"""
        cur = await self.conn.execute(
            "INSERT OR IGNORE INTO seen (msg_id, created_at) VALUES (?, ?)",
            (str(msg_id), time.time()),
        )
        await self.conn.commit()
        return cur.rowcount == 1

    async def purge_old_seen(self) -> int:
        cutoff = time.time() - SEEN_TTL_SECONDS
        cur = await self.conn.execute("DELETE FROM seen WHERE created_at < ?", (cutoff,))
        await self.conn.commit()
        return cur.rowcount

    async def get_user_name(self, user_id: str) -> str | None:
        cur = await self.conn.execute(
            "SELECT name FROM users WHERE user_id = ?", (str(user_id),)
        )
        row = await cur.fetchone()
        return row[0] if row else None

    async def set_user_name(self, user_id: str, name: str) -> None:
        await self.conn.execute(
            """
            INSERT INTO users (user_id, name, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET name = excluded.name, updated_at = excluded.updated_at
            """,
            (str(user_id), name, time.time()),
        )
        await self.conn.commit()

    async def get_thread_name(self, thread_id: str) -> str | None:
        cur = await self.conn.execute(
            "SELECT name FROM threads WHERE thread_id = ?", (str(thread_id),)
        )
        row = await cur.fetchone()
        return row[0] if row else None

    async def set_thread_name(self, thread_id: str, name: str) -> None:
        await self.conn.execute(
            """
            INSERT INTO threads (thread_id, name, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(thread_id) DO UPDATE SET name = excluded.name, updated_at = excluded.updated_at
            """,
            (str(thread_id), name, time.time()),
        )
        await self.conn.commit()
