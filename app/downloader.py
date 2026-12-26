"""High-speed MTProto video downloader with parallel chunks, resume, rate-limit, and safe fallback."""

from __future__ import annotations

import asyncio
import logging
import os
import time
import weakref
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from telethon import TelegramClient
from telethon.errors import (
    AuthKeyUnregisteredError,
    FileMigrateError,
    FileReferenceExpiredError,
    FloodWaitError,
)
from telethon.network import MTProtoSender
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import Document, InputDocumentFileLocation, Message

from app.ratelimit import AsyncRateLimiter
from app.resume import (
    ResumeBitmap,
    can_resume_sequential,
    cleanup_part_files,
    meta_path_for,
    save_sequential_meta,
)

logger = logging.getLogger(__name__)

CHUNK_SIZE = 512 * 1024  # 512 KB (maximum aligned part size for upload.getFile)
SEQUENTIAL_ALIGN = 4096  # Telegram upload.getFile offset alignment

ProgressCallback = Callable[[int, int, float], Awaitable[None]]


def _write_at_offset(fd: int, offset: int, data: bytes) -> None:
    """Write chunk bytes at an exact byte offset."""
    if hasattr(os, "pwrite"):
        os.pwrite(fd, data, offset)
        return
    # Fallback for platforms without os.pwrite (e.g., Windows during local testing).
    os.lseek(fd, offset, os.SEEK_SET)
    os.write(fd, data)


# Cache exported DC auth keys and serialize ExportAuthorization per (client, dc_id)
# to prevent concurrent ImportAuthorizationRequest calls from invalidating each other.
_EXPORTED_AUTH_KEYS: weakref.WeakKeyDictionary[TelegramClient, dict[int, Any]] = (
    weakref.WeakKeyDictionary()
)
_EXPORT_LOCKS: weakref.WeakKeyDictionary[TelegramClient, dict[int, asyncio.Lock]] = (
    weakref.WeakKeyDictionary()
)


def _get_export_lock(client: TelegramClient, dc_id: int) -> asyncio.Lock:
    locks = _EXPORT_LOCKS.get(client)
    if locks is None:
        locks = {}
        _EXPORT_LOCKS[client] = locks
    lock = locks.get(dc_id)
    if lock is None:
        lock = asyncio.Lock()
        locks[dc_id] = lock
    return lock


def _get_cached_dc_auth_key(client: TelegramClient, dc_id: int) -> Any | None:
    keys = _EXPORTED_AUTH_KEYS.get(client)
    return keys.get(dc_id) if keys else None


def _set_cached_dc_auth_key(client: TelegramClient, dc_id: int, auth_key: Any) -> None:
    keys = _EXPORTED_AUTH_KEYS.get(client)
    if keys is None:
        keys = {}
        _EXPORTED_AUTH_KEYS[client] = keys
    keys[dc_id] = auth_key


def _clear_cached_dc_auth_key(client: TelegramClient, dc_id: int) -> None:
    keys = _EXPORTED_AUTH_KEYS.get(client)
    if keys:
        keys.pop(dc_id, None)


async def _connect_sender_with_key(
    client: TelegramClient, dc_id: int, auth_key: Any
) -> MTProtoSender:
    dc = await client._get_dc(dc_id)
    sender = MTProtoSender(auth_key, loggers=client._log)
    await sender.connect(
        client._connection(
            dc.ip_address,
            dc.port,
            dc.id,
            loggers=client._log,
            proxy=client._proxy,
        )
    )
    return sender


async def _open_dc_sender(client: TelegramClient, dc_id: int) -> MTProtoSender:
    """Open an authenticated MTProtoSender to the target Telegram datacenter.

    For foreign DCs, serializes ExportAuthorization/ImportAuthorization once per
    (client, dc_id) and reuses the exported auth_key across all parallel workers.
    """
    if dc_id == client.session.dc_id:
        return await _connect_sender_with_key(client, dc_id, client.session.auth_key)

    cached_key = _get_cached_dc_auth_key(client, dc_id)
    if cached_key is not None:
        return await _connect_sender_with_key(client, dc_id, cached_key)

    lock = _get_export_lock(client, dc_id)
    async with lock:
        cached_key = _get_cached_dc_auth_key(client, dc_id)
        if cached_key is not None:
            return await _connect_sender_with_key(client, dc_id, cached_key)

        sender = await client._create_exported_sender(dc_id)
        auth_key = getattr(sender, "auth_key", None)
        if auth_key is not None:
            _set_cached_dc_auth_key(client, dc_id, auth_key)
        return sender


async def _close_senders(senders: list[MTProtoSender]) -> None:
    for sender in senders:
        try:
            await sender.disconnect()
        except Exception:
            logger.debug("断开临时下载连接时发生可忽略异常", exc_info=True)


async def _refresh_document(client: TelegramClient, message: Message) -> Document:
    """Re-fetch message to obtain a fresh file_reference when a huge download takes long."""
    refreshed = await client.get_messages(message.chat_id, ids=message.id)
    if refreshed is None or refreshed.document is None:
        raise FileReferenceExpiredError(request=None)
    return refreshed.document


def _build_location(doc: Document) -> InputDocumentFileLocation:
    return InputDocumentFileLocation(
        id=doc.id,
        access_hash=doc.access_hash,
        file_reference=doc.file_reference,
        thumb_size="",
    )


async def _open_dc_senders(
    client: TelegramClient, dc_id: int, count: int
) -> list[MTProtoSender]:
    """Open multiple senders cleanly, priming foreign-DC auth once before parallelizing."""
    if count <= 0:
        return []

    is_foreign_dc = hasattr(client, "session") and dc_id != client.session.dc_id
    opened: list[MTProtoSender] = []
    remaining = count

    if is_foreign_dc and _get_cached_dc_auth_key(client, dc_id) is None:
        # Prime the exported auth_key once before fanning out the remaining workers.
        first = await _open_dc_sender(client, dc_id)
        opened.append(first)
        remaining -= 1

    if remaining > 0:
        results = await asyncio.gather(
            *(_open_dc_sender(client, dc_id) for _ in range(remaining)),
            return_exceptions=True,
        )
        first_exc: BaseException | None = None
        for item in results:
            if isinstance(item, BaseException):
                if first_exc is None:
                    first_exc = item
            else:
                opened.append(item)
        if first_exc is not None:
            await _close_senders(opened)
            raise first_exc

    return opened


class _ParallelSetupError(RuntimeError):
    """Raised when parallel DC senders cannot be initialized before any chunk lands."""


async def _parallel_download(
    client: TelegramClient,
    message: Message,
    doc: Document,
    part_path: Path,
    worker_count: int,
    on_progress: ProgressCallback | None,
    *,
    file_unique_id: str,
    rate_limiter: AsyncRateLimiter | None = None,
    resume: bool = True,
) -> None:
    file_size = doc.size
    meta_path = meta_path_for(part_path)

    bitmap: ResumeBitmap | None = None
    resuming = False
    if resume and part_path.exists():
        loaded = ResumeBitmap.load(
            meta_path,
            file_unique_id=file_unique_id,
            file_size=file_size,
            chunk_size=CHUNK_SIZE,
        )
        if loaded is not None:
            bitmap = loaded
            resuming = True

    if bitmap is None:
        bitmap = ResumeBitmap(
            file_unique_id=file_unique_id,
            file_size=file_size,
            chunk_size=CHUNK_SIZE,
        )

    pending = bitmap.pending_parts()
    resumed_bytes = bitmap.completed_bytes()
    if resuming and resumed_bytes > 0:
        logger.info(
            "断点续传生效：%s（已落盘 %d/%d 片，剩余 %d 片）",
            part_path.name,
            bitmap.completed_part_count(),
            bitmap.total_parts,
            len(pending),
        )

    if not pending:
        # All chunks were already downloaded on disk before interruption.
        if on_progress is not None:
            await on_progress(file_size, file_size, 0.0)
        return

    dc_id = doc.dc_id
    downloaded = resumed_bytes
    session_downloaded = 0
    started_at = time.monotonic()
    write_lock = asyncio.Lock()
    ref_lock = asyncio.Lock()
    meta_lock = asyncio.Lock()
    chunks_since_save = 0
    last_meta_save = started_at
    location = _build_location(doc)

    flags = os.O_WRONLY | os.O_CREAT | getattr(os, "O_BINARY", 0)
    if not resuming:
        flags |= os.O_TRUNC
    fd = os.open(part_path, flags, 0o644)
    bitmap.save(meta_path)
    completed_all = False

    try:
        if on_progress is not None and resumed_bytes > 0:
            await on_progress(downloaded, file_size, 0.0)

        for migrate_round in range(3):
            pending = bitmap.pending_parts()
            if not pending:
                break

            effective_workers = max(1, min(worker_count, len(pending)))
            senders: list[MTProtoSender] = []
            try:
                try:
                    senders = await _open_dc_senders(client, dc_id, effective_workers)
                except FileMigrateError as exc:
                    logger.info("建连阶段触发 DC 迁移：%s -> %s", dc_id, exc.new_dc)
                    dc_id = exc.new_dc
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if bitmap.completed_part_count() == 0:
                        raise _ParallelSetupError(f"初始化并发下载连接失败: {exc}") from exc
                    raise

                part_queue: asyncio.Queue[int] = asyncio.Queue()
                for idx in pending:
                    part_queue.put_nowait(idx)

                async def worker(sender: MTProtoSender) -> None:
                    nonlocal downloaded, session_downloaded, location, chunks_since_save, last_meta_save
                    active_sender = sender
                    while True:
                        try:
                            part_idx = part_queue.get_nowait()
                        except asyncio.QueueEmpty:
                            return

                        offset = part_idx * CHUNK_SIZE
                        limit = CHUNK_SIZE
                        expected_bytes = min(limit, max(0, file_size - offset)) if file_size > 0 else limit
                        max_attempts = 6
                        for attempt in range(max_attempts):
                            try:
                                if rate_limiter is not None and expected_bytes > 0:
                                    await rate_limiter.acquire(expected_bytes)
                                async with ref_lock:
                                    current_loc = location
                                result = await active_sender.send(
                                    GetFileRequest(location=current_loc, offset=offset, limit=limit)
                                )
                                data = result.bytes
                                if hasattr(os, "pwrite"):
                                    await asyncio.to_thread(_write_at_offset, fd, offset, data)
                                else:
                                    async with write_lock:
                                        _write_at_offset(fd, offset, data)

                                async with meta_lock:
                                    if not bitmap.is_done(part_idx):
                                        bitmap.mark_done(part_idx)
                                        downloaded += len(data)
                                        session_downloaded += len(data)
                                        chunks_since_save += 1
                                        now = time.monotonic()
                                        if chunks_since_save >= 8 or (now - last_meta_save) >= 2.0:
                                            bitmap.save(meta_path)
                                            chunks_since_save = 0
                                            last_meta_save = now
                                    cur_downloaded = downloaded
                                    cur_session = session_downloaded

                                if on_progress is not None:
                                    elapsed = max(0.001, time.monotonic() - started_at)
                                    await on_progress(cur_downloaded, file_size, cur_session / elapsed)
                                break
                            except FloodWaitError as exc:
                                wait_sec = exc.seconds + 1
                                logger.warning("触发 Telegram FloodWait，等待 %s 秒", wait_sec)
                                await asyncio.sleep(wait_sec)
                            except FileReferenceExpiredError:
                                async with ref_lock:
                                    if location.file_reference == current_loc.file_reference:
                                        new_doc = await _refresh_document(client, message)
                                        location = _build_location(new_doc)
                            except FileMigrateError:
                                raise
                            except AuthKeyUnregisteredError:
                                _clear_cached_dc_auth_key(client, dc_id)
                                raise
                            except asyncio.CancelledError:
                                raise
                            except Exception as exc:
                                if attempt == max_attempts - 1:
                                    raise RuntimeError(f"分片 {part_idx} 下载失败: {exc}") from exc
                                await asyncio.sleep(min(12.0, 1.5 * (attempt + 1)))
                                if not active_sender.is_connected():
                                    try:
                                        reopened = await _open_dc_sender(client, dc_id)
                                        try:
                                            idx_in_list = senders.index(active_sender)
                                            senders[idx_in_list] = reopened
                                        except ValueError:
                                            senders.append(reopened)
                                        active_sender = reopened
                                    except Exception:
                                        logger.debug("重连分片下载连接失败，稍后重试", exc_info=True)

                        part_queue.task_done()

                worker_tasks = [asyncio.create_task(worker(sender)) for sender in senders]
                try:
                    await asyncio.gather(*worker_tasks)
                    break
                except FileMigrateError as exc:
                    for wt in worker_tasks:
                        if not wt.done():
                            wt.cancel()
                    await asyncio.gather(*worker_tasks, return_exceptions=True)
                    if migrate_round == 2:
                        raise RuntimeError(f"多次 DC 迁移后仍无法完成下载（目标 DC {exc.new_dc}）") from exc
                    logger.info(
                        "分片请求触发 DC 迁移：%s -> %s（已保留 %d/%d 片进度）",
                        dc_id,
                        exc.new_dc,
                        bitmap.completed_part_count(),
                        bitmap.total_parts,
                    )
                    dc_id = exc.new_dc
                    bitmap.save(meta_path)
                except BaseException:
                    for wt in worker_tasks:
                        if not wt.done():
                            wt.cancel()
                    await asyncio.gather(*worker_tasks, return_exceptions=True)
                    raise
            finally:
                await _close_senders(senders)

        if bitmap.pending_parts():
            raise RuntimeError(f"分片下载未完成，仍缺 {len(bitmap.pending_parts())} 片")

        os.fsync(fd)
        completed_all = True
    finally:
        try:
            if not completed_all:
                os.fsync(fd)
                bitmap.save(meta_path)
        except OSError:
            pass
        os.close(fd)


async def _sequential_download(
    client: TelegramClient,
    doc: Document,
    part_path: Path,
    on_progress: ProgressCallback | None,
    *,
    file_unique_id: str,
    rate_limiter: AsyncRateLimiter | None = None,
    resume: bool = True,
) -> None:
    """Sequential stream download with offset resume and global rate limiting."""
    file_size = doc.size
    meta_path = meta_path_for(part_path)

    resume_offset = 0
    if resume and part_path.exists() and can_resume_sequential(
        meta_path, file_unique_id=file_unique_id, file_size=file_size
    ):
        existing_size = part_path.stat().st_size
        if 0 < existing_size < file_size:
            resume_offset = (existing_size // SEQUENTIAL_ALIGN) * SEQUENTIAL_ALIGN

    mode = "r+b" if resume_offset > 0 else "wb"
    save_sequential_meta(meta_path, file_unique_id=file_unique_id, file_size=file_size)

    downloaded = resume_offset
    session_downloaded = 0
    started_at = time.monotonic()

    with open(part_path, mode) as fp:
        if resume_offset > 0:
            fp.seek(resume_offset)
            fp.truncate(resume_offset)
            logger.info("顺序流断点续传：%s（从 %d B 继续）", part_path.name, resume_offset)
            if on_progress is not None:
                await on_progress(downloaded, file_size, 0.0)

        async for chunk in client.iter_download(doc, offset=resume_offset, request_size=CHUNK_SIZE):
            if not chunk:
                continue
            if rate_limiter is not None:
                await rate_limiter.acquire(len(chunk))
            await asyncio.to_thread(fp.write, chunk)
            downloaded += len(chunk)
            session_downloaded += len(chunk)
            if on_progress is not None:
                elapsed = max(0.001, time.monotonic() - started_at)
                await on_progress(downloaded, file_size, session_downloaded / elapsed)

        fp.flush()
        os.fsync(fp.fileno())


async def download_video_to_nas(
    client: TelegramClient,
    message: Message,
    doc: Document,
    part_path: Path,
    final_path: Path,
    *,
    workers: int,
    parallel_threshold_bytes: int,
    file_unique_id: str | None = None,
    on_progress: ProgressCallback | None = None,
    rate_limiter: AsyncRateLimiter | None = None,
    resume: bool = True,
    final_path_provider: Callable[[], Path] | None = None,
) -> Path:
    """Download a Telegram video to a .part file with resume support, then atomically rename."""
    part_path.parent.mkdir(parents=True, exist_ok=True)
    uid = file_unique_id or str(doc.id)
    meta_path = meta_path_for(part_path)

    if not resume:
        cleanup_part_files(part_path)

    use_parallel = workers > 1 and doc.size >= parallel_threshold_bytes
    if use_parallel:
        try:
            await _parallel_download(
                client,
                message,
                doc,
                part_path,
                workers,
                on_progress,
                file_unique_id=uid,
                rate_limiter=rate_limiter,
                resume=resume,
            )
        except asyncio.CancelledError:
            raise
        except _ParallelSetupError as exc:
            logger.warning("并发分片初始化失败，自动回退顺序流下载: %s", exc)
            cleanup_part_files(part_path)
            use_parallel = False

    if not use_parallel:
        await _sequential_download(
            client,
            doc,
            part_path,
            on_progress,
            file_unique_id=uid,
            rate_limiter=rate_limiter,
            resume=resume,
        )

    actual_size = part_path.stat().st_size if part_path.exists() else 0
    if doc.size > 0 and actual_size != doc.size:
        # Size mismatch indicates corrupted temp file; clean it so next retry starts fresh.
        cleanup_part_files(part_path)
        raise IOError(f"文件大小校验不一致：期望 {doc.size} B，实际 {actual_size} B")

    resolved_final = final_path_provider() if final_path_provider is not None else final_path
    resolved_final.parent.mkdir(parents=True, exist_ok=True)
    os.replace(part_path, resolved_final)
    try:
        if meta_path.exists():
            meta_path.unlink()
    except OSError:
        pass
    return resolved_final
