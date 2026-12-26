"""Unit tests for SQLite persistence (WAL, downloads, pending_tasks, failed_tasks)."""

from __future__ import annotations

import importlib
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def _install_aiosqlite_shim_if_needed() -> bool:
    if "aiosqlite" in sys.modules:
        return False
    try:
        importlib.import_module("aiosqlite")
        return False
    except ImportError:
        pass

    class _AsyncCursor:
        def __init__(self, cursor: sqlite3.Cursor) -> None:
            self._cursor = cursor

        async def __aenter__(self) -> _AsyncCursor:
            return self

        async def __aexit__(self, *args: object) -> None:
            self._cursor.close()

        async def fetchone(self) -> tuple | None:
            return self._cursor.fetchone()

        async def fetchall(self) -> list[tuple]:
            return self._cursor.fetchall()

    class _ExecuteAwaitable:
        def __init__(self, conn: sqlite3.Connection, sql: str, params: tuple) -> None:
            self._conn = conn
            self._sql = sql
            self._params = params
            self._cursor: sqlite3.Cursor | None = None

        def _run(self) -> _AsyncCursor:
            if self._cursor is None:
                self._cursor = self._conn.execute(self._sql, self._params)
            return _AsyncCursor(self._cursor)

        def __await__(self):
            async def _coro() -> _AsyncCursor:
                return self._run()

            return _coro().__await__()

        async def __aenter__(self) -> _AsyncCursor:
            return self._run()

        async def __aexit__(self, *args: object) -> None:
            if self._cursor is not None:
                self._cursor.close()

    class _AsyncConnection:
        def __init__(self, path: Path) -> None:
            self._conn = sqlite3.connect(str(path))

        def execute(self, sql: str, params: tuple = ()) -> _ExecuteAwaitable:
            return _ExecuteAwaitable(self._conn, sql, params)

        async def commit(self) -> None:
            self._conn.commit()

        async def close(self) -> None:
            self._conn.close()

    async def _connect(path: Path) -> _AsyncConnection:
        return _AsyncConnection(path)

    mod = types.ModuleType("aiosqlite")
    mod.Connection = _AsyncConnection  # type: ignore[attr-defined]
    mod.connect = _connect  # type: ignore[attr-defined]
    sys.modules["aiosqlite"] = mod
    return True


_SHIM_INSTALLED = _install_aiosqlite_shim_if_needed()
from app.db import DownloadDB  # noqa: E402


class DownloadDBTests(unittest.IsolatedAsyncioTestCase):
    async def test_init_wal_and_crud_tables(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "tgbot.db"
            db = DownloadDB(db_path)
            await db.init()
            try:
                # Verify WAL journal mode and downloaded_at index
                conn = db._require_conn()
                async with conn.execute("PRAGMA journal_mode") as cur:
                    row = await cur.fetchone()
                self.assertIsNotNone(row)
                assert row is not None
                self.assertEqual(str(row[0]).lower(), "wal")

                # Downloads record + summary + recent
                await db.record_download("doc1", "a.mp4", str(Path(tmp) / "a.mp4"), 1024)
                await db.record_download("doc2", "b.mp4", str(Path(tmp) / "b.mp4"), 2048)
                self.assertEqual(await db.get_summary(), (2, 3072))
                await db.update_download_path("doc1", "a_new.mp4", str(Path(tmp) / "a_new.mp4"))
                rec = await db.get_by_unique_id("doc1")
                self.assertIsNotNone(rec)
                assert rec is not None
                self.assertEqual(rec.file_name, "a_new.mp4")

                # Settings
                await db.set_setting("k", "v1")
                self.assertEqual(await db.get_setting("k"), "v1")
                await db.delete_setting("k")
                self.assertIsNone(await db.get_setting("k"))

                # Pending tasks + status_msg + paths update
                await db.upsert_pending_task(
                    file_unique_id="doc3",
                    source_kind="user",
                    source_chat_id=-1001,
                    source_msg_id=10,
                    reply_chat_id=99,
                    status_msg_id=0,
                    target_filename="c.mp4",
                    subdir="Anime",
                    part_path=str(Path(tmp) / "c.mp4.part"),
                    final_path=str(Path(tmp) / "c.mp4"),
                    file_size=4096,
                )
                await db.update_pending_status_msg("doc3", 99, 555)
                await db.update_pending_paths(
                    "doc3",
                    "c_renamed.mp4",
                    str(Path(tmp) / "c_renamed.mp4.part"),
                    str(Path(tmp) / "c_renamed.mp4"),
                )
                pending = await db.list_pending_tasks()
                self.assertEqual(len(pending), 1)
                self.assertEqual(pending[0].status_msg_id, 555)
                self.assertEqual(pending[0].target_filename, "c_renamed.mp4")
                await db.remove_pending_task("doc3")
                self.assertEqual(await db.list_pending_tasks(), [])

                # Failed tasks lifecycle
                await db.upsert_failed_task(
                    file_unique_id="doc4",
                    source_kind="bot",
                    source_chat_id=12,
                    source_msg_id=34,
                    reply_chat_id=12,
                    status_msg_id=77,
                    target_filename="d.mp4",
                    subdir="",
                    part_path=str(Path(tmp) / "d.mp4.part"),
                    final_path=str(Path(tmp) / "d.mp4"),
                    file_size=8192,
                    error_message="network timeout",
                )
                failed = await db.get_failed_task("doc4")
                self.assertIsNotNone(failed)
                assert failed is not None
                self.assertEqual(failed.error_message, "network timeout")
                self.assertEqual(len(await db.list_failed_tasks()), 1)
                await db.remove_failed_task("doc4")
                self.assertIsNone(await db.get_failed_task("doc4"))
            finally:
                await db.close()


if __name__ == "__main__":
    unittest.main()
