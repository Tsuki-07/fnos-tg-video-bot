"""Async SQLite persistence for deduplication and download history."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import aiosqlite


@dataclass(frozen=True)
class DownloadRecord:
    file_unique_id: str
    file_name: str
    saved_path: str
    file_size: int
    downloaded_at: str


@dataclass(frozen=True)
class PendingTaskRecord:
    task_id: int
    file_unique_id: str
    source_kind: str  # "bot" | "user"
    source_chat_id: int
    source_msg_id: int
    reply_chat_id: int
    status_msg_id: int
    target_filename: str
    subdir: str
    part_path: str
    final_path: str
    file_size: int
    created_at: str


@dataclass(frozen=True)
class FailedTaskRecord:
    file_unique_id: str
    source_kind: str  # "bot" | "user"
    source_chat_id: int
    source_msg_id: int
    reply_chat_id: int
    status_msg_id: int
    target_filename: str
    subdir: str
    part_path: str
    final_path: str
    file_size: int
    error_message: str
    failed_at: str


class DownloadDB:
    """Stores completed video downloads to prevent duplicates."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def init(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self._db_path)
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA busy_timeout=5000")
        await self._conn.execute("PRAGMA synchronous=NORMAL")
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS downloads (
                file_unique_id TEXT PRIMARY KEY,
                file_name TEXT NOT NULL,
                saved_path TEXT NOT NULL,
                file_size INTEGER NOT NULL,
                downloaded_at TEXT NOT NULL
            )
            """
        )
        await self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_downloads_downloaded_at
            ON downloads (downloaded_at DESC)
            """
        )
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pending_tasks (
                task_id INTEGER PRIMARY KEY AUTOINCREMENT,
                file_unique_id TEXT NOT NULL UNIQUE,
                source_kind TEXT NOT NULL,
                source_chat_id INTEGER NOT NULL,
                source_msg_id INTEGER NOT NULL,
                reply_chat_id INTEGER NOT NULL,
                status_msg_id INTEGER NOT NULL,
                target_filename TEXT NOT NULL,
                subdir TEXT NOT NULL DEFAULT '',
                part_path TEXT NOT NULL,
                final_path TEXT NOT NULL,
                file_size INTEGER NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS failed_tasks (
                file_unique_id TEXT PRIMARY KEY,
                source_kind TEXT NOT NULL,
                source_chat_id INTEGER NOT NULL,
                source_msg_id INTEGER NOT NULL,
                reply_chat_id INTEGER NOT NULL,
                status_msg_id INTEGER NOT NULL,
                target_filename TEXT NOT NULL,
                subdir TEXT NOT NULL DEFAULT '',
                part_path TEXT NOT NULL,
                final_path TEXT NOT NULL,
                file_size INTEGER NOT NULL,
                error_message TEXT NOT NULL DEFAULT '',
                failed_at TEXT NOT NULL
            )
            """
        )
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    def _require_conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("DownloadDB 尚未初始化")
        return self._conn

    async def get_by_unique_id(self, file_unique_id: str) -> DownloadRecord | None:
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT file_unique_id, file_name, saved_path, file_size, downloaded_at
            FROM downloads
            WHERE file_unique_id = ?
            """,
            (file_unique_id,),
        ) as cursor:
            row = await cursor.fetchone()
        if not row:
            return None
        return DownloadRecord(*row)

    async def record_download(
        self,
        file_unique_id: str,
        file_name: str,
        saved_path: str,
        file_size: int,
    ) -> None:
        conn = self._require_conn()
        now_iso = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
        await conn.execute(
            """
            INSERT INTO downloads (file_unique_id, file_name, saved_path, file_size, downloaded_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(file_unique_id) DO UPDATE SET
                file_name = excluded.file_name,
                saved_path = excluded.saved_path,
                file_size = excluded.file_size,
                downloaded_at = excluded.downloaded_at
            """,
            (file_unique_id, file_name, saved_path, file_size, now_iso),
        )
        await conn.commit()

    async def update_download_path(
        self, file_unique_id: str, file_name: str, saved_path: str
    ) -> None:
        conn = self._require_conn()
        await conn.execute(
            """
            UPDATE downloads
            SET file_name = ?, saved_path = ?
            WHERE file_unique_id = ?
            """,
            (file_name, saved_path, file_unique_id),
        )
        await conn.commit()

    async def list_recent(self, limit: int = 10) -> list[DownloadRecord]:
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT file_unique_id, file_name, saved_path, file_size, downloaded_at
            FROM downloads
            ORDER BY downloaded_at DESC
            LIMIT ?
            """,
            (limit,),
        ) as cursor:
            rows = await cursor.fetchall()
        return [DownloadRecord(*row) for row in rows]

    async def get_summary(self) -> tuple[int, int]:
        conn = self._require_conn()
        async with conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(file_size), 0) FROM downloads"
        ) as cursor:
            row = await cursor.fetchone()
        if not row:
            return 0, 0
        return int(row[0]), int(row[1])

    async def get_setting(self, key: str) -> str | None:
        conn = self._require_conn()
        async with conn.execute(
            "SELECT value FROM settings WHERE key = ?",
            (key,),
        ) as cursor:
            row = await cursor.fetchone()
        if not row:
            return None
        return str(row[0])

    async def set_setting(self, key: str, value: str) -> None:
        conn = self._require_conn()
        await conn.execute(
            """
            INSERT INTO settings (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, value),
        )
        await conn.commit()

    async def delete_setting(self, key: str) -> None:
        conn = self._require_conn()
        await conn.execute("DELETE FROM settings WHERE key = ?", (key,))
        await conn.commit()

    async def upsert_pending_task(
        self,
        *,
        file_unique_id: str,
        source_kind: str,
        source_chat_id: int,
        source_msg_id: int,
        reply_chat_id: int,
        status_msg_id: int,
        target_filename: str,
        subdir: str,
        part_path: str,
        final_path: str,
        file_size: int,
    ) -> None:
        conn = self._require_conn()
        now_iso = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
        await conn.execute(
            """
            INSERT INTO pending_tasks (
                file_unique_id, source_kind, source_chat_id, source_msg_id,
                reply_chat_id, status_msg_id, target_filename, subdir,
                part_path, final_path, file_size, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(file_unique_id) DO UPDATE SET
                source_kind = excluded.source_kind,
                source_chat_id = excluded.source_chat_id,
                source_msg_id = excluded.source_msg_id,
                reply_chat_id = excluded.reply_chat_id,
                status_msg_id = excluded.status_msg_id,
                target_filename = excluded.target_filename,
                subdir = excluded.subdir,
                part_path = excluded.part_path,
                final_path = excluded.final_path,
                file_size = excluded.file_size
            """,
            (
                file_unique_id,
                source_kind,
                source_chat_id,
                source_msg_id,
                reply_chat_id,
                status_msg_id,
                target_filename,
                subdir,
                part_path,
                final_path,
                file_size,
                now_iso,
            ),
        )
        await conn.commit()

    async def remove_pending_task(self, file_unique_id: str) -> None:
        conn = self._require_conn()
        await conn.execute(
            "DELETE FROM pending_tasks WHERE file_unique_id = ?",
            (file_unique_id,),
        )
        await conn.commit()

    async def clear_pending_tasks(self) -> None:
        conn = self._require_conn()
        await conn.execute("DELETE FROM pending_tasks")
        await conn.commit()

    async def list_pending_tasks(self) -> list[PendingTaskRecord]:
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT
                task_id, file_unique_id, source_kind, source_chat_id, source_msg_id,
                reply_chat_id, status_msg_id, target_filename, subdir,
                part_path, final_path, file_size, created_at
            FROM pending_tasks
            ORDER BY task_id ASC
            """
        ) as cursor:
            rows = await cursor.fetchall()
        return [PendingTaskRecord(*row) for row in rows]

    async def update_pending_status_msg(
        self, file_unique_id: str, reply_chat_id: int, status_msg_id: int
    ) -> None:
        conn = self._require_conn()
        await conn.execute(
            """
            UPDATE pending_tasks
            SET reply_chat_id = ?, status_msg_id = ?
            WHERE file_unique_id = ?
            """,
            (reply_chat_id, status_msg_id, file_unique_id),
        )
        await conn.commit()

    async def update_pending_paths(
        self,
        file_unique_id: str,
        target_filename: str,
        part_path: str,
        final_path: str,
    ) -> None:
        conn = self._require_conn()
        await conn.execute(
            """
            UPDATE pending_tasks
            SET target_filename = ?, part_path = ?, final_path = ?
            WHERE file_unique_id = ?
            """,
            (target_filename, part_path, final_path, file_unique_id),
        )
        await conn.commit()

    async def upsert_failed_task(
        self,
        *,
        file_unique_id: str,
        source_kind: str,
        source_chat_id: int,
        source_msg_id: int,
        reply_chat_id: int,
        status_msg_id: int,
        target_filename: str,
        subdir: str,
        part_path: str,
        final_path: str,
        file_size: int,
        error_message: str,
    ) -> None:
        conn = self._require_conn()
        now_iso = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
        await conn.execute(
            """
            INSERT INTO failed_tasks (
                file_unique_id, source_kind, source_chat_id, source_msg_id,
                reply_chat_id, status_msg_id, target_filename, subdir,
                part_path, final_path, file_size, error_message, failed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(file_unique_id) DO UPDATE SET
                source_kind = excluded.source_kind,
                source_chat_id = excluded.source_chat_id,
                source_msg_id = excluded.source_msg_id,
                reply_chat_id = excluded.reply_chat_id,
                status_msg_id = excluded.status_msg_id,
                target_filename = excluded.target_filename,
                subdir = excluded.subdir,
                part_path = excluded.part_path,
                final_path = excluded.final_path,
                file_size = excluded.file_size,
                error_message = excluded.error_message,
                failed_at = excluded.failed_at
            """,
            (
                file_unique_id,
                source_kind,
                source_chat_id,
                source_msg_id,
                reply_chat_id,
                status_msg_id,
                target_filename,
                subdir,
                part_path,
                final_path,
                file_size,
                error_message,
                now_iso,
            ),
        )
        await conn.commit()

    async def get_failed_task(self, file_unique_id: str) -> FailedTaskRecord | None:
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT
                file_unique_id, source_kind, source_chat_id, source_msg_id,
                reply_chat_id, status_msg_id, target_filename, subdir,
                part_path, final_path, file_size, error_message, failed_at
            FROM failed_tasks
            WHERE file_unique_id = ?
            """,
            (file_unique_id,),
        ) as cursor:
            row = await cursor.fetchone()
        if not row:
            return None
        return FailedTaskRecord(*row)

    async def remove_failed_task(self, file_unique_id: str) -> None:
        conn = self._require_conn()
        await conn.execute(
            "DELETE FROM failed_tasks WHERE file_unique_id = ?",
            (file_unique_id,),
        )
        await conn.commit()

    async def list_failed_tasks(self) -> list[FailedTaskRecord]:
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT
                file_unique_id, source_kind, source_chat_id, source_msg_id,
                reply_chat_id, status_msg_id, target_filename, subdir,
                part_path, final_path, file_size, error_message, failed_at
            FROM failed_tasks
            ORDER BY failed_at DESC
            """
        ) as cursor:
            rows = await cursor.fetchall()
        return [FailedTaskRecord(*row) for row in rows]
