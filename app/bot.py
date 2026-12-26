"""Telethon bot handlers, authorization whitelist, persistent resumable queue, and controls."""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from telethon import Button, TelegramClient, events
from telethon.errors import ChannelPrivateError, FloodWaitError, MessageNotModifiedError
from telethon.tl.types import (
    Document,
    DocumentAttributeAnimated,
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    Message,
)

from app.commands import handle_command, register_bot_commands
from app.config import Config
from app.db import DownloadDB, FailedTaskRecord, PendingTaskRecord
from app.downloader import CHUNK_SIZE, download_video_to_nas
from app.filename import (
    VIDEO_EXTENSIONS,
    allocate_unique_paths,
    build_renamed_filename,
    build_target_filename,
    format_bytes,
    format_duration,
    sanitize_subdir_name,
)
from app.links import ParsedMessageLink, extract_telegram_links
from app.login import LoginManager, LoginState, format_user_identity
from app.ratelimit import AsyncRateLimiter, format_speed_limit
from app.resume import (
    cleanup_orphan_parts,
    cleanup_part_files,
    get_resumed_bytes,
    matches_part_owner,
    meta_path_for,
)
from app.scheduler import SpeedSchedule

logger = logging.getLogger(__name__)

SPEED_LIMIT_SETTING_KEY = "download_speed_limit_bps"
SPEED_SCHEDULE_SETTING_KEY = "speed_schedule_json"
MIN_SIZE_SETTING_KEY = "filter_min_size_bytes"
MIN_DURATION_SETTING_KEY = "filter_min_duration_sec"
DIR_MODE_SETTING_KEY = "download_dir_mode"

_format_user_identity = format_user_identity  # backward-compatible alias


@dataclass
class VideoTask:
    source_client: TelegramClient
    source_kind: str  # "bot" | "user"
    message: Message
    doc: Document
    file_unique_id: str
    target_filename: str
    subdir: str
    part_path: Path
    final_path: Path
    reply_chat_id: int
    status_message: Message | None


@dataclass
class ActiveProgressState:
    downloaded: int = 0
    total: int = 0
    speed_bps: float = 0.0


@dataclass
class RenameState:
    kind: str  # "single" | "batch"
    target_id: str  # file_unique_id or batch_id


@dataclass
class BatchItem:
    file_unique_id: str
    filename: str
    file_size: int
    duration_sec: float


@dataclass
class BatchGroup:
    batch_id: str
    items: list[BatchItem]


class SpeedSmoother:
    """Exponential moving average (EMA) download speed estimator to prevent jittery ETA."""

    def __init__(
        self,
        initial_bytes: int = 0,
        *,
        now: float | None = None,
        alpha: float = 0.35,
    ) -> None:
        self._alpha = max(0.05, min(1.0, alpha))
        self._prev_bytes = max(0, int(initial_bytes))
        self._prev_time = time.monotonic() if now is None else now
        self._ema_bps = 0.0

    @property
    def speed_bps(self) -> float:
        return self._ema_bps

    def reset_sample(self, downloaded: int, *, now: float | None = None) -> None:
        self._prev_bytes = max(0, int(downloaded))
        self._prev_time = time.monotonic() if now is None else now

    def update(
        self,
        downloaded: int,
        *,
        now: float | None = None,
        fallback_speed: float = 0.0,
    ) -> float:
        ts = time.monotonic() if now is None else now
        delta_time = ts - self._prev_time
        if delta_time >= 0.5:
            delta_bytes = max(0, int(downloaded) - self._prev_bytes)
            instant = delta_bytes / delta_time
            if self._ema_bps <= 0.0:
                self._ema_bps = instant
            else:
                self._ema_bps = self._alpha * instant + (1.0 - self._alpha) * self._ema_bps
            self._prev_time = ts
            self._prev_bytes = max(0, int(downloaded))
        return self._ema_bps if self._ema_bps > 0.0 else max(0.0, fallback_speed)


def extract_video_document(message: Message) -> tuple[Document, str | None] | None:
    """Return (Document, original_filename) if message contains a downloadable video."""
    doc = message.document
    if not isinstance(doc, Document):
        return None

    is_animated = any(isinstance(attr, DocumentAttributeAnimated) for attr in doc.attributes)
    if is_animated:
        return None

    original_name: str | None = None
    for attr in doc.attributes:
        if isinstance(attr, DocumentAttributeFilename) and attr.file_name:
            original_name = attr.file_name
            break

    mime = (doc.mime_type or "").lower()
    ext = Path(original_name).suffix.lower() if original_name else ""
    is_video = bool(message.video) or mime.startswith("video/") or ext in VIDEO_EXTENSIONS
    if not is_video:
        return None

    return doc, original_name


def extract_video_duration(doc: Document) -> float:
    """Return video duration in seconds if available on document attributes."""
    for attr in doc.attributes:
        if isinstance(attr, DocumentAttributeVideo):
            return float(getattr(attr, "duration", 0) or 0)
    return 0.0


def _render_progress_bar(ratio: float, width: int = 12) -> str:
    clamped = max(0.0, min(1.0, ratio))
    filled = int(round(clamped * width))
    return f"[{'█' * filled}{'░' * (width - filled)}]"


def _cancel_buttons(file_unique_id: str) -> list[list[Button]]:
    """Inline action row for queued and active download cards (rename + cancel)."""
    return [
        [
            Button.inline("✏️ 改名", data=f"rename:{file_unique_id}".encode("utf-8")),
            Button.inline("❌ 取消下载", data=f"cancel:{file_unique_id}".encode("utf-8")),
        ]
    ]


def _batch_rename_buttons(batch_id: str) -> list[list[Button]]:
    return [[Button.inline("✏️ 批量改名（自动 _1, _2）", data=f"rename_batch:{batch_id}".encode("utf-8"))]]


def _retry_buttons(file_unique_id: str) -> list[list[Button]]:
    return [[Button.inline("🔄 重试下载", data=f"retry:{file_unique_id}".encode("utf-8"))]]


async def safe_edit_message(
    message: Message | None,
    text: str,
    *,
    buttons: Any = ...,
) -> bool:
    """Safely edit a Telegram status message without letting UI errors abort downloads."""
    if message is None:
        return False
    kwargs: dict[str, Any] = {}
    if buttons is not ...:
        kwargs["buttons"] = buttons
    try:
        await message.edit(text, **kwargs)
        return True
    except MessageNotModifiedError:
        return True
    except FloodWaitError as exc:
        logger.debug("编辑状态消息触发 Telegram 限流（%ss），跳过本次刷新", exc.seconds)
        return False
    except Exception:
        logger.debug("编辑状态消息失败（消息可能已被删除）", exc_info=True)
        return False


class VideoBotService:
    """Manages Telegram event handlers, optional userbot session, resumable queue, and scheduler."""

    SPEED_LIMIT_SETTING_KEY = SPEED_LIMIT_SETTING_KEY
    SPEED_SCHEDULE_SETTING_KEY = SPEED_SCHEDULE_SETTING_KEY
    MIN_SIZE_SETTING_KEY = MIN_SIZE_SETTING_KEY
    MIN_DURATION_SETTING_KEY = MIN_DURATION_SETTING_KEY
    DIR_MODE_SETTING_KEY = DIR_MODE_SETTING_KEY

    AUTO_RETRY_DELAYS: tuple[float, ...] = (5.0, 15.0)
    ALBUM_DEBOUNCE_SEC: float = 0.8

    def __init__(
        self,
        client: TelegramClient,
        config: Config,
        db: DownloadDB,
        *,
        user_client: TelegramClient | None = None,
        rate_limiter: AsyncRateLimiter | None = None,
        speed_schedule: SpeedSchedule | None = None,
        min_video_size_bytes: int | None = None,
        min_video_duration_sec: int | None = None,
        dir_mode: str = "flat",
    ) -> None:
        self.client = client
        self.user_client = user_client
        self.config = config
        self.db = db
        self.rate_limiter = rate_limiter or AsyncRateLimiter(config.download_speed_limit_bps)
        self.speed_schedule = speed_schedule
        self.min_video_size_bytes = (
            config.min_video_size_bytes if min_video_size_bytes is None else max(0, min_video_size_bytes)
        )
        self.min_video_duration_sec = (
            config.min_video_duration_sec if min_video_duration_sec is None else max(0, min_video_duration_sec)
        )
        self.dir_mode = dir_mode or "flat"
        self.display_dir = os.getenv("DISPLAY_DOWNLOAD_DIR", str(config.download_dir))

        self.login_manager = LoginManager(user_client, self.ensure_user_connected)

        self.queue: asyncio.Queue[VideoTask] = asyncio.Queue()
        self.active_files: dict[str, str] = {}
        self._active_tasks: dict[str, VideoTask] = {}
        self._active_progress: dict[str, ActiveProgressState] = {}
        self._active_download_tasks: dict[str, asyncio.Task[Any]] = {}
        self._queued_tasks: dict[str, VideoTask] = {}
        self._reserved_by_fid: dict[str, tuple[Path, Path]] = {}
        self._in_flight_ids: set[str] = set()
        self._cancelled_ids: set[str] = set()
        self._album_buffers: dict[tuple[int, int], list[events.NewMessage.Event]] = {}
        self._album_timers: dict[tuple[int, int], asyncio.Task[None]] = {}
        self._rename_states: dict[int, RenameState] = {}
        self._batches: dict[str, BatchGroup] = {}
        self._batch_seq: int = 0
        self._completed_status_messages: dict[str, Message] = {}
        self._workers: list[asyncio.Task[None]] = []
        self._scheduler_task: asyncio.Task[None] | None = None
        self._last_schedule_window: bool | None = None
        self._shutting_down = False

    @property
    def queued_count(self) -> int:
        return len(self._queued_tasks)

    def list_queued_tasks(self) -> list[VideoTask]:
        return list(self._queued_tasks.values())

    def current_total_speed_bps(self) -> float:
        if self.rate_limiter.is_paused:
            return 0.0
        return sum(state.speed_bps for state in self._active_progress.values())

    def protected_part_paths(self) -> set[Path]:
        paths: set[Path] = set()
        for part_path, _ in self._reserved_by_fid.values():
            paths.add(part_path)
        for task in self._queued_tasks.values():
            paths.add(task.part_path)
        for task in self._active_tasks.values():
            paths.add(task.part_path)
        return paths

    def _all_reserved_paths(self, *, exclude_fid: str | None = None) -> set[Path]:
        reserved: set[Path] = set()
        for fid, (part_path, final_path) in self._reserved_by_fid.items():
            if exclude_fid is not None and fid == exclude_fid:
                continue
            reserved.add(part_path)
            reserved.add(final_path)
        return reserved

    def _reserve_paths(self, fid: str, part_path: Path, final_path: Path) -> None:
        self._reserved_by_fid[fid] = (part_path, final_path)

    def _release_paths(self, fid: str) -> None:
        self._reserved_by_fid.pop(fid, None)

    def _resumed_bytes_for(self, part_path: Path, file_unique_id: str, file_size: int) -> int:
        return get_resumed_bytes(
            part_path,
            file_unique_id=file_unique_id,
            file_size=file_size,
            chunk_size=CHUNK_SIZE,
        )

    async def safe_edit(
        self, message: Message | None, text: str, *, buttons: Any = ...
    ) -> bool:
        return await safe_edit_message(message, text, buttons=buttons)

    async def register_bot_commands(self) -> None:
        await register_bot_commands(self.client)

    def register_handlers(self) -> None:
        @self.client.on(events.NewMessage(incoming=True))
        async def on_message(event: events.NewMessage.Event) -> None:
            await self._handle_incoming_message(event)

        @self.client.on(events.CallbackQuery())
        async def on_callback(event: events.CallbackQuery.Event) -> None:
            if event.sender_id not in self.config.allowed_user_ids:
                await event.answer("无权操作", alert=True)
                return
            data = (event.data or b"").decode("utf-8", errors="ignore")
            if data.startswith("cancel:"):
                fid = data.split(":", 1)[1]
                cancelled = await self.cancel_task(fid)
                if cancelled:
                    await event.answer("已取消该下载任务")
                else:
                    await event.answer("任务已完成或不存在")
                return
            if data.startswith("retry:"):
                fid = data.split(":", 1)[1]
                outcome = await self.retry_failed_task(fid, event)
                if outcome == "queued":
                    await event.answer("已重新加入下载队列")
                elif outcome == "already_active":
                    await event.answer("该任务已在下载队列中")
                elif outcome == "not_found":
                    await event.answer("找不到该失败记录（可能已重试或过期）", alert=True)
                else:
                    await event.answer(outcome, alert=True)
                return
            if data.startswith("rename:"):
                fid = data.split(":", 1)[1]
                await self._start_single_rename(event, fid)
                return
            if data.startswith("rename_batch:"):
                batch_id = data.split(":", 1)[1]
                await self._start_batch_rename(event, batch_id)
                return

    def start_workers(self) -> None:
        self._shutting_down = False
        self._workers = [
            asyncio.create_task(self._worker_loop(idx + 1), name=f"dl-worker-{idx + 1}")
            for idx in range(self.config.max_concurrent_downloads)
        ]
        self._scheduler_task = asyncio.create_task(self._schedule_loop(), name="speed-scheduler")

    async def stop_workers(self) -> None:
        self._shutting_down = True
        for timer in list(self._album_timers.values()):
            timer.cancel()
        if self._album_timers:
            await asyncio.gather(*self._album_timers.values(), return_exceptions=True)
        self._album_timers.clear()
        self._album_buffers.clear()
        if self._scheduler_task is not None:
            self._scheduler_task.cancel()
            await asyncio.gather(self._scheduler_task, return_exceptions=True)
            self._scheduler_task = None
        for task in self._workers:
            task.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()

    async def recover_pending_tasks(self) -> None:
        """Clean dead orphan .part files and restore interrupted downloads from SQLite."""
        records = await self.db.list_pending_tasks()
        keep_parts = {Path(rec.part_path) for rec in records}
        deleted_cnt, freed = cleanup_orphan_parts(self.config.download_dir, keep_parts)
        if deleted_cnt > 0:
            logger.info("启动清理残留临时文件：%d 个（释放 %s）", deleted_cnt, format_bytes(freed))

        if not records:
            return

        logger.info("检测到 %d 个未完成下载任务，正在尝试自动恢复...", len(records))
        restored = 0
        for rec in records:
            try:
                ok = await self._restore_single_pending(rec)
                if ok:
                    restored += 1
            except Exception as exc:
                logger.warning("恢复待下载任务失败 (%s): %s", rec.target_filename, exc)
        logger.info("任务恢复完成：已重新入队 %d / %d 个", restored, len(records))

    async def _restore_single_pending(self, rec: PendingTaskRecord) -> bool:
        if rec.file_unique_id in self._in_flight_ids:
            return False

        if rec.source_kind == "user":
            if self.user_client is None:
                logger.warning("跳过恢复任务 %s：未配置个人账号会话", rec.target_filename)
                return False
            user_client = await self.ensure_user_connected()
            if not await user_client.is_user_authorized():
                logger.warning("跳过恢复任务 %s：个人账号会话尚未登录", rec.target_filename)
                return False
            source_client = user_client
        else:
            source_client = self.client

        msg = await self._fetch_message_with_cache_refresh(
            source_client, rec.source_chat_id, rec.source_msg_id
        )
        extracted = extract_video_document(msg) if isinstance(msg, Message) else None
        if msg is None or extracted is None:
            logger.warning("源消息已失效，清理待恢复任务：%s", rec.target_filename)
            cleanup_part_files(Path(rec.part_path))
            await self.db.remove_pending_task(rec.file_unique_id)
            return False

        doc, _ = extracted
        part_path = Path(rec.part_path)
        final_path = Path(rec.final_path)
        existing_size = self._resumed_bytes_for(part_path, rec.file_unique_id, doc.size)
        resume_hint = f"（已保留 {format_bytes(existing_size)} 进度）" if existing_size > 0 else ""

        status_msg: Message | None = None
        if rec.status_msg_id > 0:
            fetched_status = await self.client.get_messages(rec.reply_chat_id, ids=rec.status_msg_id)
            if isinstance(fetched_status, Message):
                status_msg = fetched_status
                await safe_edit_message(
                    status_msg,
                    f"♻️ **重启后自动恢复排队**：`{final_path.name}`{resume_hint}\n"
                    f"📦 大小：{format_bytes(doc.size)}",
                    buttons=_cancel_buttons(rec.file_unique_id),
                )
            else:
                try:
                    status_msg = await self.client.send_message(
                        rec.reply_chat_id,
                        f"♻️ **重启后自动恢复下载**：`{final_path.name}`{resume_hint}\n"
                        f"📦 大小：{format_bytes(doc.size)}",
                        buttons=_cancel_buttons(rec.file_unique_id),
                    )
                    await self.db.update_pending_status_msg(
                        rec.file_unique_id, rec.reply_chat_id, int(status_msg.id)
                    )
                except Exception:
                    status_msg = None

        task = VideoTask(
            source_client=source_client,
            source_kind=rec.source_kind,
            message=msg,
            doc=doc,
            file_unique_id=rec.file_unique_id,
            target_filename=rec.target_filename,
            subdir=rec.subdir,
            part_path=part_path,
            final_path=final_path,
            reply_chat_id=rec.reply_chat_id,
            status_message=status_msg,
        )
        self._reserve_paths(rec.file_unique_id, part_path, final_path)
        self._in_flight_ids.add(rec.file_unique_id)
        self._queued_tasks[rec.file_unique_id] = task
        await self.queue.put(task)
        return True

    async def _schedule_loop(self) -> None:
        """Periodically apply time-window speed schedule on window boundary transitions."""
        while True:
            try:
                await self.apply_schedule_if_needed(force=False)
                await asyncio.sleep(15)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("定时限速检查异常", exc_info=True)
                await asyncio.sleep(30)

    def reset_schedule_window(self) -> None:
        self._last_schedule_window = None

    async def apply_schedule_if_needed(self, *, force: bool) -> None:
        schedule = self.speed_schedule
        if schedule is None or not schedule.enabled:
            self._last_schedule_window = None
            return
        in_window = schedule.is_in_window()
        if force or self._last_schedule_window is None or in_window != self._last_schedule_window:
            self._last_schedule_window = in_window
            target = schedule.target_limit_bps()
            if target != self.rate_limiter.limit_bps:
                self.rate_limiter.set_limit(target)
                await self.db.set_setting(SPEED_LIMIT_SETTING_KEY, str(target))
                logger.info("定时限速自动切换 -> %s", format_speed_limit(target))

    def _display_path(self, saved_path: Path) -> str:
        try:
            rel = saved_path.relative_to(self.config.download_dir)
            return f"{self.display_dir.rstrip('/')}/{rel.as_posix()}"
        except ValueError:
            return f"{self.display_dir.rstrip('/')}/{saved_path.name}"

    def dir_mode_summary(self) -> str:
        if self.dir_mode == "channel":
            return "按来源频道/群组自动建子目录"
        if self.dir_mode.startswith("custom:"):
            sub = self.dir_mode.split(":", 1)[1]
            return f"固定子目录 `{sub}`"
        return "平铺根目录"

    def filter_summary(self) -> str:
        parts: list[str] = []
        if self.min_video_size_bytes > 0:
            parts.append(f"体积 ≥ {format_bytes(self.min_video_size_bytes)}")
        if self.min_video_duration_sec > 0:
            parts.append(f"时长 ≥ {self.min_video_duration_sec} 秒")
        return "，".join(parts) if parts else "未启用（接收全部视频）"

    def _check_video_filter(self, doc: Document) -> str | None:
        if self.min_video_size_bytes > 0 and 0 < doc.size < self.min_video_size_bytes:
            return f"体积 {format_bytes(doc.size)} 小于阈值 {format_bytes(self.min_video_size_bytes)}"
        if self.min_video_duration_sec > 0:
            duration = extract_video_duration(doc)
            if 0 < duration < self.min_video_duration_sec:
                return f"时长 {int(duration)} 秒小于阈值 {self.min_video_duration_sec} 秒"
        return None

    async def _resolve_subdir(self, source_client: TelegramClient, target_message: Message) -> str:
        if self.dir_mode.startswith("custom:"):
            return sanitize_subdir_name(self.dir_mode.split(":", 1)[1])
        if self.dir_mode != "channel":
            return ""

        title: str | None = None
        fwd = getattr(target_message, "fwd_from", None)
        if fwd is not None:
            if getattr(fwd, "from_name", None):
                title = str(fwd.from_name)
            elif getattr(fwd, "from_id", None) is not None:
                try:
                    entity = await source_client.get_entity(fwd.from_id)
                    title = (
                        getattr(entity, "title", None)
                        or getattr(entity, "first_name", None)
                        or getattr(entity, "username", None)
                    )
                except Exception:
                    pass
        if not title:
            chat = getattr(target_message, "chat", None)
            if chat is None:
                try:
                    chat = await target_message.get_chat()
                except Exception:
                    chat = None
            if chat is not None and getattr(chat, "title", None):
                title = str(chat.title)

        return sanitize_subdir_name(title) if title else "直接转发"

    async def ensure_user_connected(self) -> TelegramClient:
        if self.user_client is None:
            raise RuntimeError("当前未初始化个人账号会话客户端")
        if not self.user_client.is_connected():
            await self.user_client.connect()
        return self.user_client

    def _build_progress_text(
        self,
        filename: str,
        downloaded: int,
        total_bytes: int,
        display_speed: float,
    ) -> str:
        safe_total = total_bytes or 1
        ratio = downloaded / safe_total
        remaining = max(0, safe_total - downloaded)
        paused = self.rate_limiter.is_paused
        eta = "--:--" if paused else (format_duration(remaining / display_speed) if display_speed > 0 else "--:--")
        limit_hint = (
            f"（限速 {format_speed_limit(self.rate_limiter.limit_bps, include_mbps=False)}）"
            if self.rate_limiter.is_limited
            else ""
        )
        pause_prefix = "⏸️ **已暂停**" if paused else "⏬ **正在下载**"
        speed_label = "0 B/s（已暂停）" if paused else f"{format_bytes(display_speed)}/s{limit_hint}"
        return (
            f"{pause_prefix}：`{filename}`\n"
            f"{_render_progress_bar(ratio)} {ratio * 100:.1f}%\n"
            f"📦 {format_bytes(downloaded)} / {format_bytes(safe_total)}\n"
            f"🚀 速度：{speed_label} · 剩余：{eta}"
        )

    def format_active_lines(self) -> list[str]:
        lines: list[str] = []
        for fid, name in self.active_files.items():
            prog = self._active_progress.get(fid)
            if prog and prog.total > 0:
                pct = min(100.0, prog.downloaded * 100.0 / prog.total)
                if self.rate_limiter.is_paused:
                    lines.append(f"  • `{name}`（{pct:.1f}% · 已暂停）")
                elif prog.speed_bps > 0:
                    lines.append(f"  • `{name}`（{pct:.1f}% · {format_bytes(prog.speed_bps)}/s）")
                else:
                    lines.append(f"  • `{name}`（{pct:.1f}%）")
            else:
                lines.append(f"  • `{name}`")
        return lines

    async def refresh_active_cards(self) -> None:
        """Immediately refresh active download cards (e.g. right after /pause or /resume)."""
        for fid, task in list(self._active_tasks.items()):
            if task.status_message is None:
                continue
            prog = self._active_progress.get(fid)
            if prog is None:
                continue
            text = self._build_progress_text(
                task.final_path.name,
                prog.downloaded,
                prog.total or task.doc.size or 1,
                prog.speed_bps,
            )
            await safe_edit_message(task.status_message, text, buttons=_cancel_buttons(fid))

    async def cancel_task(self, file_unique_id: str) -> bool:
        found = False
        self._cancelled_ids.add(file_unique_id)

        active_dl = self._active_download_tasks.get(file_unique_id)
        if active_dl is not None:
            active_dl.cancel()
            found = True

        queued = self._queued_tasks.pop(file_unique_id, None)
        if queued is not None:
            found = True
            self._in_flight_ids.discard(file_unique_id)
            self._release_paths(file_unique_id)
            cleanup_part_files(queued.part_path)
            await self.db.remove_pending_task(file_unique_id)
            await safe_edit_message(
                queued.status_message,
                f"🚫 **已取消排队**：`{queued.final_path.name}`",
                buttons=None,
            )

        return found

    async def cancel_all_tasks(self) -> int:
        fids = list(set(self._active_download_tasks.keys()) | set(self._queued_tasks.keys()))
        count = 0
        for fid in fids:
            if await self.cancel_task(fid):
                count += 1
        await self.db.clear_pending_tasks()
        return count

    async def retry_failed_task(
        self, file_unique_id: str, event: events.CallbackQuery.Event | None = None
    ) -> str:
        """Re-enqueue a previously failed task while preserving any remaining .part progress."""
        if file_unique_id in self._in_flight_ids:
            return "already_active"

        rec: FailedTaskRecord | None = await self.db.get_failed_task(file_unique_id)
        if rec is None:
            return "not_found"

        if rec.source_kind == "user":
            if self.user_client is None:
                return "未配置个人账号会话，无法重试"
            try:
                user_client = await self.ensure_user_connected()
                if not await user_client.is_user_authorized():
                    return "个人账号尚未登录，请先 /login"
            except Exception as exc:
                return f"个人账号连接失败：{exc}"
            source_client = user_client
        else:
            source_client = self.client

        try:
            msg = await self._fetch_message_with_cache_refresh(
                source_client, rec.source_chat_id, rec.source_msg_id
            )
        except Exception as exc:
            return f"读取原消息失败：{exc}"

        extracted = extract_video_document(msg) if isinstance(msg, Message) else None
        if msg is None or extracted is None:
            await self.db.remove_failed_task(file_unique_id)
            return "原消息已失效或被删除，无法重试"

        doc, _ = extracted
        part_path = Path(rec.part_path)
        final_path = Path(rec.final_path)
        target_dir = final_path.parent
        target_dir.mkdir(parents=True, exist_ok=True)
        reserved = self._all_reserved_paths(exclude_fid=file_unique_id)
        if (
            final_path.exists()
            or final_path in reserved
            or part_path in reserved
        ):
            part_path, final_path = allocate_unique_paths(
                target_dir, rec.target_filename, reserved_paths=reserved
            )

        resumed_bytes = self._resumed_bytes_for(part_path, file_unique_id, doc.size)
        resume_hint = f"\n♻️ 已保留断点进度：{format_bytes(resumed_bytes)}" if resumed_bytes > 0 else ""

        self._cancelled_ids.discard(file_unique_id)
        self._in_flight_ids.add(file_unique_id)
        self._reserve_paths(file_unique_id, part_path, final_path)

        status_msg: Message | None = None
        if event is not None:
            try:
                status_msg = await event.get_message()
            except Exception:
                status_msg = None
        if status_msg is None and rec.status_msg_id > 0:
            try:
                fetched = await self.client.get_messages(rec.reply_chat_id, ids=rec.status_msg_id)
                if isinstance(fetched, Message):
                    status_msg = fetched
            except Exception:
                status_msg = None

        queue_pos = self.queued_count + len(self.active_files) + 1
        card_text = (
            f"🔄 **已重新加入队列（第 {queue_pos} 位）**：`{final_path.name}`\n"
            f"📦 大小：{format_bytes(doc.size)}{resume_hint}"
        )
        if status_msg is not None:
            edited = await safe_edit_message(
                status_msg, card_text, buttons=_cancel_buttons(file_unique_id)
            )
            if not edited:
                status_msg = None
        if status_msg is None:
            try:
                status_msg = await self.client.send_message(
                    rec.reply_chat_id, card_text, buttons=_cancel_buttons(file_unique_id)
                )
            except Exception:
                status_msg = None

        await self.db.remove_failed_task(file_unique_id)
        await self.db.upsert_pending_task(
            file_unique_id=file_unique_id,
            source_kind=rec.source_kind,
            source_chat_id=rec.source_chat_id,
            source_msg_id=rec.source_msg_id,
            reply_chat_id=int(status_msg.chat_id) if status_msg is not None else rec.reply_chat_id,
            status_msg_id=int(status_msg.id) if status_msg is not None else 0,
            target_filename=final_path.name,
            subdir=rec.subdir,
            part_path=str(part_path),
            final_path=str(final_path),
            file_size=int(doc.size),
        )

        task = VideoTask(
            source_client=source_client,
            source_kind=rec.source_kind,
            message=msg,
            doc=doc,
            file_unique_id=file_unique_id,
            target_filename=final_path.name,
            subdir=rec.subdir,
            part_path=part_path,
            final_path=final_path,
            reply_chat_id=int(status_msg.chat_id) if status_msg is not None else rec.reply_chat_id,
            status_message=status_msg,
        )
        self._queued_tasks[file_unique_id] = task
        await self.queue.put(task)
        return "queued"

    async def _enqueue_video(
        self,
        event: events.NewMessage.Event,
        target_message: Message,
        source_client: TelegramClient,
        source_kind: str,
        extracted: tuple[Document, str | None],
        *,
        fallback_caption: str | None = None,
        quiet_skip: bool = False,
        silent_queue_card: bool = False,
    ) -> str:
        doc, original_name = extracted
        file_unique_id = str(doc.id)

        filter_reason = self._check_video_filter(doc)
        if filter_reason is not None:
            if not quiet_skip:
                await event.reply(f"⏭️ 已按过滤规则跳过该视频：{filter_reason}")
            return "filtered"

        if file_unique_id in self._in_flight_ids:
            if not quiet_skip:
                await event.reply("⏳ 这个视频已经在下载队列里了，无需重复提交。")
            return "duplicate"

        existing = await self.db.get_by_unique_id(file_unique_id)
        if existing and Path(existing.saved_path).exists():
            if not quiet_skip:
                await event.reply(
                    f"♻️ 这个视频已经下载过啦（跳过重复保存）：\n"
                    f"📄 文件：`{existing.file_name}`\n"
                    f"📦 大小：{format_bytes(existing.file_size)}\n"
                    f"📁 路径：`{self._display_path(Path(existing.saved_path))}`"
                )
            return "duplicate"

        caption = (
            getattr(target_message, "raw_text", None)
            or getattr(target_message, "message", None)
            or fallback_caption
        )
        target_name = build_target_filename(
            original_name=original_name,
            mime_type=doc.mime_type,
            msg_id=target_message.id,
            caption=caption,
        )
        subdir = await self._resolve_subdir(source_client, target_message)
        target_dir = self.config.download_dir / subdir if subdir else self.config.download_dir
        target_dir.mkdir(parents=True, exist_ok=True)

        reserved = self._all_reserved_paths(exclude_fid=file_unique_id)
        candidate_final = target_dir / target_name
        candidate_part = candidate_final.with_name(f"{candidate_final.name}.part")
        if (
            not candidate_final.exists()
            and candidate_final not in reserved
            and candidate_part not in reserved
            and matches_part_owner(
                candidate_part, file_unique_id=file_unique_id, file_size=doc.size
            )
        ):
            part_path, final_path = candidate_part, candidate_final
        else:
            part_path, final_path = allocate_unique_paths(
                target_dir, target_name, reserved_paths=reserved
            )

        # Reserve synchronously BEFORE any await so concurrent album/batch enqueues never collide.
        self._cancelled_ids.discard(file_unique_id)
        self._in_flight_ids.add(file_unique_id)
        self._reserve_paths(file_unique_id, part_path, final_path)

        reply_chat_id = int(event.chat_id)
        status_msg: Message | None = None
        if not silent_queue_card:
            queue_pos = self.queued_count + len(self.active_files) + 1
            pause_hint = "\n⏸️ 当前处于暂停状态，发 `/resume` 后开始下载。" if self.rate_limiter.is_paused else ""
            subdir_hint = f"\n📂 目录：`{subdir}`" if subdir else ""
            try:
                status_msg = await event.reply(
                    f"⏳ 已加入下载队列（第 {queue_pos} 位）：\n"
                    f"📄 文件：`{final_path.name}`{subdir_hint}\n"
                    f"📦 大小：{format_bytes(doc.size)}{pause_hint}",
                    buttons=_cancel_buttons(file_unique_id),
                )
                reply_chat_id = int(status_msg.chat_id)
            except Exception:
                self._in_flight_ids.discard(file_unique_id)
                self._release_paths(file_unique_id)
                raise

        await self.db.remove_failed_task(file_unique_id)
        await self.db.upsert_pending_task(
            file_unique_id=file_unique_id,
            source_kind=source_kind,
            source_chat_id=int(target_message.chat_id),
            source_msg_id=int(target_message.id),
            reply_chat_id=reply_chat_id,
            status_msg_id=int(status_msg.id) if status_msg is not None else 0,
            target_filename=final_path.name,
            subdir=subdir,
            part_path=str(part_path),
            final_path=str(final_path),
            file_size=int(doc.size),
        )

        task = VideoTask(
            source_client=source_client,
            source_kind=source_kind,
            message=target_message,
            doc=doc,
            file_unique_id=file_unique_id,
            target_filename=final_path.name,
            subdir=subdir,
            part_path=part_path,
            final_path=final_path,
            reply_chat_id=reply_chat_id,
            status_message=status_msg,
        )
        self._queued_tasks[file_unique_id] = task
        await self.queue.put(task)
        return "queued"

    @staticmethod
    def _extract_forward_channel_ref(message: Message) -> tuple[int, int] | None:
        """Extract (peer_id, channel_post_id) when a forwarded message carries channel provenance."""
        fwd = getattr(message, "fwd_from", None)
        if fwd is None:
            return None
        channel_post = getattr(fwd, "channel_post", None)
        if not isinstance(channel_post, int) or channel_post <= 0:
            return None
        from_id = getattr(fwd, "from_id", None)
        if from_id is None:
            return None
        channel_id = getattr(from_id, "channel_id", None)
        if isinstance(channel_id, int) and channel_id > 0:
            return int(f"-100{channel_id}"), channel_post
        if isinstance(from_id, int) and from_id < 0:
            return from_id, channel_post
        return None

    def cancel_rename(self, sender_id: int) -> bool:
        return self._rename_states.pop(sender_id, None) is not None

    def _register_batch(self, items: list[BatchItem]) -> BatchGroup:
        self._batch_seq += 1
        batch_id = f"b{self._batch_seq}"
        group = BatchGroup(batch_id=batch_id, items=list(items))
        self._batches[batch_id] = group
        while len(self._batches) > 60:
            oldest = next(iter(self._batches))
            self._batches.pop(oldest, None)
        return group

    def _remember_completed_card(self, fid: str, message: Message | None) -> None:
        if message is None:
            return
        self._completed_status_messages[fid] = message
        while len(self._completed_status_messages) > 60:
            oldest = next(iter(self._completed_status_messages))
            self._completed_status_messages.pop(oldest, None)

    def _current_display_name(self, fid: str, fallback: str) -> str:
        active = self._active_tasks.get(fid)
        if active is not None:
            return active.final_path.name
        queued = self._queued_tasks.get(fid)
        if queued is not None:
            return queued.final_path.name
        return fallback

    def _format_batch_items_preview(self, items: list[BatchItem], *, max_show: int = 10) -> str:
        lines: list[str] = []
        for idx, item in enumerate(items[:max_show], start=1):
            cur_name = self._current_display_name(item.file_unique_id, item.filename)
            dur = f" · {format_duration(item.duration_sec)}" if item.duration_sec > 0 else ""
            lines.append(f"  {idx}. `{cur_name}`（{format_bytes(item.file_size)}{dur}）")
        if len(items) > max_show:
            lines.append(f"  … 等共 {len(items)} 个视频")
        return "\n".join(lines)

    async def _reply_batch_summary(
        self,
        event: events.NewMessage.Event,
        header: str,
        queued_items: list[BatchItem],
        *,
        dup_cnt: int,
        filtered_cnt: int,
        silent_cards: bool,
    ) -> None:
        summary_parts = [f"入队 {len(queued_items)} 个"]
        if dup_cnt:
            summary_parts.append(f"跳过重复 {dup_cnt} 个")
        if filtered_cnt:
            summary_parts.append(f"按过滤跳过 {filtered_cnt} 个")

        lines = [f"{header}：{'，'.join(summary_parts)}。"]
        buttons: list[list[Button]] | None = None
        if queued_items:
            lines.append(self._format_batch_items_preview(queued_items))
            if silent_cards:
                pause_hint = "（当前已暂停，发 `/resume` 开始）" if self.rate_limiter.is_paused else ""
                lines.append(
                    f"各视频开始下载时会自动弹出进度卡，发 `/queue` 可查看完整队列{pause_hint}。"
                )
            if len(queued_items) >= 2:
                group = self._register_batch(queued_items)
                buttons = _batch_rename_buttons(group.batch_id)
            else:
                buttons = _cancel_buttons(queued_items[0].file_unique_id)

        await event.reply("\n".join(lines), buttons=buttons)

    def _allocate_final_only(
        self,
        target_dir: Path,
        desired_name: str,
        *,
        reserved_paths: set[Path],
        ignore_existing_path: Path | None = None,
    ) -> Path:
        """Allocate a unique final_path without touching an active task's .part file."""
        target_dir.mkdir(parents=True, exist_ok=True)
        parsed = Path(desired_name)
        stem, suffix = parsed.stem, parsed.suffix
        norm_reserved = {os.path.normcase(os.path.abspath(str(p))) for p in reserved_paths}
        norm_ignore = (
            os.path.normcase(os.path.abspath(str(ignore_existing_path)))
            if ignore_existing_path is not None
            else None
        )
        candidate = target_dir / desired_name
        counter = 2
        while True:
            cand_norm = os.path.normcase(os.path.abspath(str(candidate)))
            exists_conflict = candidate.exists() and cand_norm != norm_ignore
            if not exists_conflict and cand_norm not in norm_reserved:
                return candidate
            candidate = target_dir / f"{stem}_{counter}{suffix}"
            counter += 1

    async def _start_single_rename(
        self, event: events.CallbackQuery.Event, file_unique_id: str
    ) -> None:
        cur_name: str | None = None
        state_label = ""
        if file_unique_id in self._active_tasks:
            cur_name = self._active_tasks[file_unique_id].final_path.name
            state_label = "下载中"
        elif file_unique_id in self._queued_tasks:
            cur_name = self._queued_tasks[file_unique_id].final_path.name
            state_label = "排队中"
        else:
            existing = await self.db.get_by_unique_id(file_unique_id)
            if existing and Path(existing.saved_path).exists():
                cur_name = existing.file_name
                state_label = "已完成"

        if cur_name is None:
            await event.answer("该任务不存在或已取消", alert=True)
            return

        self._rename_states[event.sender_id] = RenameState(kind="single", target_id=file_unique_id)
        await event.answer("请直接发送新文件名")
        await self.client.send_message(
            event.chat_id,
            f"✏️ **修改文件名**（{state_label}）\n"
            f"当前：`{cur_name}`\n\n"
            "请直接回复新的视频名称（无需写扩展名，自动保留原格式；发送 `/cancel` 取消）：",
        )

    async def _start_batch_rename(
        self, event: events.CallbackQuery.Event, batch_id: str
    ) -> None:
        group = self._batches.get(batch_id)
        if group is None or not group.items:
            await event.answer("该批次记录已过期（重启后会清空批次索引）", alert=True)
            return

        self._rename_states[event.sender_id] = RenameState(kind="batch", target_id=batch_id)
        await event.answer("请回复批量命名模板")
        preview = self._format_batch_items_preview(group.items)
        await self.client.send_message(
            event.chat_id,
            f"✏️ **批量修改文件名**（共 {len(group.items)} 个视频，按原消息显示顺序编号）\n"
            f"{preview}\n\n"
            "回复方式：\n"
            "• 直接发名称（如 `海贼王剧场版`）→ 自动命名为 `海贼王剧场版_1`、`海贼王剧场版_2`...\n"
            "• 若频道顺序发反了，发 `倒序 海贼王剧场版` → 自动反向编号\n"
            f"• 或分行发送 {len(group.items)} 个名字（每行一个）→ 逐一精确命名\n"
            "发送 `/cancel` 取消。",
        )

    async def rename_single_task(
        self,
        file_unique_id: str,
        new_title: str,
        *,
        suffix_index: int | None = None,
        extra_excluded_fids: set[str] | None = None,
        extra_reserved_paths: set[Path] | None = None,
        staged_completed_path: Path | None = None,
    ) -> tuple[bool, str, str]:
        """Rename an active, queued, or already-completed video cleanly.

        Returns (ok, final_filename, state_tag).
        """
        excluded = {file_unique_id} | (extra_excluded_fids or set())
        reserved = self._all_reserved_paths()
        for efid in excluded:
            pair = self._reserved_by_fid.get(efid)
            if pair is not None:
                reserved.discard(pair[0])
                reserved.discard(pair[1])
        if extra_reserved_paths:
            reserved.update(extra_reserved_paths)

        # 1) Actively downloading: keep live .part path untouched, only redirect final_path!
        active = self._active_tasks.get(file_unique_id)
        if active is not None:
            desired_name = build_renamed_filename(
                new_title, active.final_path.name, suffix_index=suffix_index
            )
            if desired_name == active.final_path.name and extra_reserved_paths is None:
                return True, active.final_path.name, "unchanged"
            new_final = self._allocate_final_only(
                active.final_path.parent,
                desired_name,
                reserved_paths=reserved,
                ignore_existing_path=active.final_path,
            )
            active.final_path = new_final
            active.target_filename = new_final.name
            self.active_files[file_unique_id] = new_final.name
            self._reserve_paths(file_unique_id, active.part_path, new_final)
            await self.db.update_pending_paths(
                file_unique_id, new_final.name, str(active.part_path), str(new_final)
            )
            prog = self._active_progress.get(file_unique_id)
            if active.status_message is not None and prog is not None:
                text = self._build_progress_text(
                    new_final.name,
                    prog.downloaded,
                    prog.total or active.doc.size or 1,
                    prog.speed_bps,
                )
                await safe_edit_message(
                    active.status_message, text, buttons=_cancel_buttons(file_unique_id)
                )
            return True, new_final.name, "active"

        # 2) Queued: move any existing .part/.meta cleanly and update queued card.
        queued = self._queued_tasks.get(file_unique_id)
        if queued is not None:
            desired_name = build_renamed_filename(
                new_title, queued.final_path.name, suffix_index=suffix_index
            )
            if desired_name == queued.final_path.name and extra_reserved_paths is None:
                return True, queued.final_path.name, "unchanged"
            new_part, new_final = allocate_unique_paths(
                queued.final_path.parent, desired_name, reserved_paths=reserved
            )
            if queued.part_path != new_part and queued.part_path.exists():
                os.replace(queued.part_path, new_part)
                old_meta = meta_path_for(queued.part_path)
                if old_meta.exists():
                    os.replace(old_meta, meta_path_for(new_part))
            queued.part_path = new_part
            queued.final_path = new_final
            queued.target_filename = new_final.name
            self._reserve_paths(file_unique_id, new_part, new_final)
            await self.db.update_pending_paths(
                file_unique_id, new_final.name, str(new_part), str(new_final)
            )
            if queued.status_message is not None:
                subdir_hint = f"\n📂 目录：`{queued.subdir}`" if queued.subdir else ""
                pause_hint = (
                    "\n⏸️ 当前处于暂停状态，发 `/resume` 后开始下载。"
                    if self.rate_limiter.is_paused
                    else ""
                )
                await safe_edit_message(
                    queued.status_message,
                    f"⏳ 排队等待中（已改名）：\n"
                    f"📄 文件：`{new_final.name}`{subdir_hint}\n"
                    f"📦 大小：{format_bytes(queued.doc.size)}{pause_hint}",
                    buttons=_cancel_buttons(file_unique_id),
                )
            return True, new_final.name, "queued"

        # 3) Already completed on NAS: rename finished file on disk + update SQLite downloads.
        existing = await self.db.get_by_unique_id(file_unique_id)
        src_path = staged_completed_path or (Path(existing.saved_path) if existing else None)
        if existing is not None and src_path is not None and src_path.exists():
            orig_name = existing.file_name
            desired_name = build_renamed_filename(
                new_title, orig_name, suffix_index=suffix_index
            )
            target_dir = Path(existing.saved_path).parent
            new_final = self._allocate_final_only(
                target_dir,
                desired_name,
                reserved_paths=reserved,
                ignore_existing_path=src_path,
            )
            if src_path != new_final:
                os.replace(src_path, new_final)
            await self.db.update_download_path(file_unique_id, new_final.name, str(new_final))
            done_msg = self._completed_status_messages.get(file_unique_id)
            if done_msg is not None:
                await safe_edit_message(
                    done_msg,
                    f"✅ **已保存到飞牛 NAS**（已改名）\n"
                    f"📄 文件：`{new_final.name}`\n"
                    f"📦 大小：{format_bytes(existing.file_size)}\n"
                    f"📁 路径：`{self._display_path(new_final)}`",
                    buttons=None,
                )
            return True, new_final.name, "completed"

        return False, "", "not_found"

    async def rename_batch_tasks(
        self, batch_id: str, raw_input: str
    ) -> tuple[bool, list[tuple[int, str, str]], str]:
        """Batch-rename all videos in a batch group to _1, _2, ... (supports reverse or per-line).

        Returns (ok, [(index, new_name, state_tag), ...], error_msg).
        """
        group = self._batches.get(batch_id)
        if group is None or not group.items:
            return False, [], "该批次记录已过期"

        lines = [ln.strip() for ln in raw_input.splitlines() if ln.strip()]
        if not lines:
            return False, [], "新名称不能为空"

        total = len(group.items)
        plan: list[tuple[BatchItem, str, int | None]] = []
        if len(lines) == total and total > 1:
            for item, line_name in zip(group.items, lines):
                plan.append((item, line_name, None))
        else:
            single_text = " ".join(lines).strip()
            reversed_order = False
            for prefix in ("倒序 ", "倒序:", "倒序：", "反序 ", "反序:", "反序：", "reverse ", "reverse:"):
                if single_text.lower().startswith(prefix):
                    reversed_order = True
                    single_text = single_text[len(prefix) :].strip()
                    break
            if not single_text:
                return False, [], "请在 `倒序` 后面填写新的视频名称"
            for idx, item in enumerate(group.items):
                part_num = (total - idx) if reversed_order else (idx + 1)
                plan.append((item, single_text, part_num))

        # Validate every target filename before mutating anything on disk.
        for item, title, part_num in plan:
            try:
                build_renamed_filename(title, item.filename, suffix_index=part_num)
            except ValueError as exc:
                return False, [], str(exc)

        batch_fids = {item.file_unique_id for item in group.items}

        # Stage already-completed files to temporary names so in-place swaps (_1 <-> _2) never collide.
        staged_completed: dict[str, tuple[Path, Path]] = {}
        try:
            for item, _, _ in plan:
                fid = item.file_unique_id
                if fid in self._active_tasks or fid in self._queued_tasks:
                    continue
                existing = await self.db.get_by_unique_id(fid)
                if existing and Path(existing.saved_path).exists():
                    old_path = Path(existing.saved_path)
                    tmp_path = old_path.with_name(f".{old_path.name}.renaming.{fid}")
                    os.replace(old_path, tmp_path)
                    staged_completed[fid] = (tmp_path, old_path)

            assigned_paths: set[Path] = set()
            results: list[tuple[int, str, str]] = []
            for idx, (item, title, part_num) in enumerate(plan, start=1):
                fid = item.file_unique_id
                staged_tmp = staged_completed[fid][0] if fid in staged_completed else None
                ok, new_name, state_tag = await self.rename_single_task(
                    fid,
                    title,
                    suffix_index=part_num,
                    extra_excluded_fids=batch_fids,
                    extra_reserved_paths=assigned_paths,
                    staged_completed_path=staged_tmp,
                )
                if ok:
                    staged_completed.pop(fid, None)
                    item.filename = new_name
                    # Record newly claimed paths so later items in this batch never collide.
                    pair = self._reserved_by_fid.get(fid)
                    if pair is not None:
                        assigned_paths.update(pair)
                    else:
                        rec = await self.db.get_by_unique_id(fid)
                        if rec:
                            assigned_paths.add(Path(rec.saved_path))
                    results.append((idx, new_name, state_tag))
                else:
                    results.append((idx, item.filename, state_tag))
            return True, results, ""
        except Exception as exc:
            # Roll back any un-applied staged completed files on unexpected error.
            for tmp_path, old_path in staged_completed.values():
                try:
                    if tmp_path.exists() and not old_path.exists():
                        os.replace(tmp_path, old_path)
                except OSError:
                    pass
            return False, [], str(exc)

    async def _handle_rename_input(
        self, event: events.NewMessage.Event, sender_id: int, text: str
    ) -> None:
        state = self._rename_states.pop(sender_id, None)
        if state is None:
            return

        if state.kind == "single":
            try:
                ok, new_name, state_tag = await self.rename_single_task(state.target_id, text)
            except ValueError as exc:
                self._rename_states[sender_id] = state
                await event.reply(f"⚠️ {exc}，请重新输入或发送 `/cancel` 取消。")
                return
            except Exception as exc:
                await event.reply(f"❌ 改名失败：`{exc}`")
                return

            if not ok:
                await event.reply("⚠️ 该任务已取消或不存在，未能修改文件名。")
                return
            tag_map = {
                "active": "下载中（完成后将保存为新名）",
                "queued": "排队中",
                "completed": "已完成（NAS 文件已同步重命名）",
                "unchanged": "文件名未变化",
            }
            await event.reply(f"✅ **已改名**：`{new_name}`（{tag_map.get(state_tag, state_tag)}）")
            return

        ok, results, err = await self.rename_batch_tasks(state.target_id, text)
        if not ok:
            if err != "该批次记录已过期":
                self._rename_states[sender_id] = state
                await event.reply(f"⚠️ {err}，请重新输入或发送 `/cancel` 取消。")
            else:
                await event.reply(f"⚠️ {err}。")
            return

        state_zh = {
            "active": "下载中",
            "queued": "排队中",
            "completed": "已同步重命名",
            "unchanged": "未变",
            "not_found": "已取消/跳过",
        }
        lines = ["✅ **批量改名完成**："]
        for idx, new_name, tag in results:
            lines.append(f"  {idx}. `{new_name}`（{state_zh.get(tag, tag)}）")
        await event.reply("\n".join(lines))

    async def _handle_incoming_message(self, event: events.NewMessage.Event) -> None:
        sender_id = event.sender_id
        if sender_id not in self.config.allowed_user_ids:
            logger.warning("忽略未授权用户消息: sender_id=%s", sender_id)
            return

        text = (event.raw_text or "").strip()
        if text.startswith("/"):
            await handle_command(self, event, text)
            return

        if self.login_manager.is_active(sender_id):
            await self.login_manager.handle_input(event, sender_id, text)
            return

        grouped_id = getattr(event.message, "grouped_id", None)
        if sender_id in self._rename_states:
            # If user forwards a video/album or sends a t.me link instead of a title, cancel rename cleanly.
            if grouped_id or extract_video_document(event.message) is not None or extract_telegram_links(text):
                self._rename_states.pop(sender_id, None)
            else:
                await self._handle_rename_input(event, sender_id, text)
                return

        if grouped_id:
            self._buffer_album_event(event, int(grouped_id))
            return

        await self._process_single_message(event)

    def _buffer_album_event(self, event: events.NewMessage.Event, grouped_id: int) -> None:
        key = (int(event.chat_id), grouped_id)
        self._album_buffers.setdefault(key, []).append(event)
        existing_timer = self._album_timers.get(key)
        if existing_timer is not None and not existing_timer.done():
            existing_timer.cancel()
        self._album_timers[key] = asyncio.create_task(
            self._flush_album_after_delay(key), name=f"album-flush-{grouped_id}"
        )

    async def _flush_album_after_delay(self, key: tuple[int, int]) -> None:
        try:
            if self.ALBUM_DEBOUNCE_SEC > 0:
                await asyncio.sleep(self.ALBUM_DEBOUNCE_SEC)
        except asyncio.CancelledError:
            return
        album_events = self._album_buffers.pop(key, [])
        self._album_timers.pop(key, None)
        if not album_events or self._shutting_down:
            return
        album_events.sort(key=lambda ev: int(ev.message.id))
        try:
            await self._process_forwarded_album(album_events)
        except Exception:
            logger.exception("处理转发相册异常")

    async def _try_expand_forwarded_channel_album(
        self, event: events.NewMessage.Event, message: Message
    ) -> bool:
        """If user forwarded a single bubble from a channel album, expand all sibling videos."""
        ref = self._extract_forward_channel_ref(message)
        if ref is None or self.user_client is None:
            return False

        try:
            user_client = await self.ensure_user_connected()
            if not await user_client.is_user_authorized():
                return False
        except Exception:
            return False

        peer_id, channel_post = ref
        try:
            orig_messages = await self._collect_link_messages(
                user_client,
                ParsedMessageLink(raw_url="", peer=peer_id, msg_id=channel_post, single=False),
            )
        except Exception:
            logger.debug("尝试展开转发消息原频道相册失败，回退常规处理", exc_info=True)
            return False

        if len(orig_messages) <= 1:
            return False

        shared_caption: str | None = None
        video_items: list[tuple[Message, tuple[Document, str | None]]] = []
        for msg in orig_messages:
            cap = (getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "").strip()
            if cap and shared_caption is None:
                shared_caption = cap
            extracted = extract_video_document(msg)
            if extracted is not None:
                video_items.append((msg, extracted))

        if len(video_items) <= 1:
            return False

        queued_items: list[BatchItem] = []
        filtered_cnt = 0
        dup_cnt = 0
        for msg, extracted in video_items:
            doc, _ = extracted
            fid = str(doc.id)
            outcome = await self._enqueue_video(
                event,
                msg,
                user_client,
                "user",
                extracted,
                fallback_caption=shared_caption,
                quiet_skip=True,
                silent_queue_card=True,
            )
            if outcome == "queued":
                queued_items.append(
                    BatchItem(
                        file_unique_id=fid,
                        filename=self._current_display_name(fid, f"{fid}.mp4"),
                        file_size=int(doc.size),
                        duration_sec=extract_video_duration(doc),
                    )
                )
            elif outcome == "filtered":
                filtered_cnt += 1
            elif outcome == "duplicate":
                dup_cnt += 1

        await self._reply_batch_summary(
            event,
            f"📦 检测到原频道相册（共 {len(video_items)} 个视频），已自动全部补齐",
            queued_items,
            dup_cnt=dup_cnt,
            filtered_cnt=filtered_cnt,
            silent_cards=True,
        )
        return True

    async def _process_forwarded_album(self, album_events: list[events.NewMessage.Event]) -> None:
        if len(album_events) == 1:
            await self._process_single_message(album_events[0])
            return

        anchor_event = album_events[0]
        shared_caption: str | None = None
        video_entries: list[tuple[events.NewMessage.Event, tuple[Document, str | None]]] = []
        all_links: list[ParsedMessageLink] = []
        seen_links: set[tuple[int | str, int, int | None]] = set()

        for ev in album_events:
            msg = ev.message
            cap = (getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "").strip()
            if cap:
                if shared_caption is None:
                    shared_caption = cap
                for link in extract_telegram_links(cap):
                    lkey = (link.peer, link.msg_id, link.end_msg_id)
                    if lkey not in seen_links:
                        seen_links.add(lkey)
                        all_links.append(link)
            extracted = extract_video_document(msg)
            if extracted is not None:
                video_entries.append((ev, extracted))

        if len(video_entries) == 1:
            ev, extracted = video_entries[0]
            await self._enqueue_video(
                ev,
                ev.message,
                self.client,
                "bot",
                extracted,
                fallback_caption=shared_caption,
            )
        elif len(video_entries) > 1:
            queued_items: list[BatchItem] = []
            filtered_cnt = 0
            dup_cnt = 0
            for ev, extracted in video_entries:
                doc, _ = extracted
                fid = str(doc.id)
                outcome = await self._enqueue_video(
                    anchor_event,
                    ev.message,
                    self.client,
                    "bot",
                    extracted,
                    fallback_caption=shared_caption,
                    quiet_skip=True,
                    silent_queue_card=True,
                )
                if outcome == "queued":
                    queued_items.append(
                        BatchItem(
                            file_unique_id=fid,
                            filename=self._current_display_name(fid, f"{fid}.mp4"),
                            file_size=int(doc.size),
                            duration_sec=extract_video_duration(doc),
                        )
                    )
                elif outcome == "filtered":
                    filtered_cnt += 1
                elif outcome == "duplicate":
                    dup_cnt += 1

            await self._reply_batch_summary(
                anchor_event,
                f"📦 转发相册处理完成（共 {len(video_entries)} 个视频）",
                queued_items,
                dup_cnt=dup_cnt,
                filtered_cnt=filtered_cnt,
                silent_cards=True,
            )

        if all_links:
            await self._handle_links(anchor_event, all_links)

    async def _process_single_message(self, event: events.NewMessage.Event) -> None:
        text = (event.raw_text or "").strip()
        links = extract_telegram_links(text)
        extracted = extract_video_document(event.message)

        expanded = await self._try_expand_forwarded_channel_album(event, event.message)
        if not expanded and extracted is not None:
            await self._enqueue_video(
                event,
                event.message,
                self.client,
                "bot",
                extracted,
            )

        if links:
            await self._handle_links(event, links)

    async def _fetch_message_with_cache_refresh(
        self, user_client: TelegramClient, peer: int | str, msg_ids: int | list[int]
    ) -> Message | list[Message | None] | None:
        try:
            return await user_client.get_messages(peer, ids=msg_ids)
        except ValueError:
            # Refresh dialogs once so Telethon caches -100... private channel access hashes.
            await user_client.get_dialogs(limit=None)
            return await user_client.get_messages(peer, ids=msg_ids)

    async def _collect_link_messages(
        self, user_client: TelegramClient, link: ParsedMessageLink
    ) -> list[Message]:
        if link.is_range:
            all_ids = link.iter_message_ids()
            collected: list[Message] = []
            for start in range(0, len(all_ids), 50):
                batch = all_ids[start : start + 50]
                fetched = await self._fetch_message_with_cache_refresh(user_client, link.peer, batch)
                if isinstance(fetched, list):
                    for item in fetched:
                        if isinstance(item, Message):
                            collected.append(item)
                elif isinstance(fetched, Message):
                    collected.append(fetched)
            collected.sort(key=lambda item: item.id)
            return collected

        primary = await self._fetch_message_with_cache_refresh(user_client, link.peer, link.msg_id)
        if not isinstance(primary, Message):
            return []

        if primary.grouped_id and not link.single:
            window_ids = list(range(max(1, link.msg_id - 9), link.msg_id + 10))
            neighbors = await user_client.get_messages(link.peer, ids=window_ids)
            grouped = [
                msg
                for msg in (neighbors if isinstance(neighbors, list) else [])
                if isinstance(msg, Message) and msg.grouped_id == primary.grouped_id
            ]
            if grouped:
                grouped.sort(key=lambda item: item.id)
                return grouped

        return [primary]

    async def _handle_links(
        self, event: events.NewMessage.Event, links: list[ParsedMessageLink]
    ) -> None:
        if self.user_client is None:
            await event.reply("⚠️ 当前未开启个人账号会话功能，暂时只能接收直接转发的视频。")
            return

        try:
            user_client = await self.ensure_user_connected()
            authorized = await user_client.is_user_authorized()
        except Exception as exc:
            await event.reply(f"❌ 检查个人账号会话失败：`{exc}`")
            return

        if not authorized:
            await event.reply(
                "🔒 下载**禁止转发**的消息链接需要先登录一次个人账号会话。\n"
                "请发送 `/login` 按提示完成绑定，之后再把链接发给我即可。"
            )
            return

        for link in links:
            try:
                messages = await self._collect_link_messages(user_client, link)
            except ChannelPrivateError:
                await event.reply(
                    f"❌ 无法读取 `{link.raw_url}`：你的个人账号未加入该私密频道/群组，或已被移出。"
                )
                continue
            except Exception as exc:
                logger.exception("解析链接失败: %s", link.raw_url)
                await event.reply(f"❌ 读取链接失败 `{link.raw_url}`：`{exc}`")
                continue

            if not messages:
                await event.reply(
                    f"❌ 未找到消息 `{link.raw_url}`（可能已被删除，或当前个人账号无权访问）。"
                )
                continue

            # For albums, share the first non-empty caption across sibling videos.
            group_captions: dict[int, str] = {}
            video_items: list[tuple[Message, tuple[Document, str | None]]] = []
            for msg in messages:
                gid = getattr(msg, "grouped_id", None)
                cap = (getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "").strip()
                if gid and cap and gid not in group_captions:
                    group_captions[gid] = cap
                extracted = extract_video_document(msg)
                if extracted is not None:
                    video_items.append((msg, extracted))

            if not video_items:
                await event.reply(f"ℹ️ 链接 `{link.raw_url}` 中没有检测到可下载的视频。")
                continue

            # Suppress per-item queue cards for multi-video batches to avoid flooding Telegram.
            is_batch = link.is_range or len(video_items) > 1
            silent_cards = len(video_items) > 1
            queued_items: list[BatchItem] = []
            filtered_cnt = 0
            dup_cnt = 0

            for msg, extracted in video_items:
                doc, _ = extracted
                fid = str(doc.id)
                gid = getattr(msg, "grouped_id", None)
                fallback_cap = group_captions.get(gid) if gid else None
                outcome = await self._enqueue_video(
                    event,
                    msg,
                    user_client,
                    "user",
                    extracted,
                    fallback_caption=fallback_cap,
                    quiet_skip=is_batch,
                    silent_queue_card=silent_cards,
                )
                if outcome == "queued":
                    queued_items.append(
                        BatchItem(
                            file_unique_id=fid,
                            filename=self._current_display_name(fid, f"{fid}.mp4"),
                            file_size=int(doc.size),
                            duration_sec=extract_video_duration(doc),
                        )
                    )
                elif outcome == "filtered":
                    filtered_cnt += 1
                elif outcome == "duplicate":
                    dup_cnt += 1

            if is_batch:
                await self._reply_batch_summary(
                    event,
                    f"📦 批量链接 `{link.raw_url}` 处理完成",
                    queued_items,
                    dup_cnt=dup_cnt,
                    filtered_cnt=filtered_cnt,
                    silent_cards=silent_cards,
                )

    async def _ensure_task_status_message(self, task: VideoTask, initial_text: str) -> None:
        """Create or update a task's progress card safely when downloading starts."""
        buttons = _cancel_buttons(task.file_unique_id)
        if task.status_message is not None:
            edited = await safe_edit_message(task.status_message, initial_text, buttons=buttons)
            if edited:
                return
        try:
            sent = await self.client.send_message(
                task.reply_chat_id, initial_text, buttons=buttons
            )
            task.status_message = sent
            await self.db.update_pending_status_msg(
                task.file_unique_id, int(sent.chat_id), int(sent.id)
            )
        except Exception:
            logger.debug("发送下载状态卡片失败，继续静默下载", exc_info=True)

    async def _wait_for_disk_space_and_resume(self, task: VideoTask) -> bool:
        """Pause and alert if NAS free space would drop below the configured threshold.

        Returns False if the task was cancelled while waiting.
        """
        while True:
            if task.file_unique_id in self._cancelled_ids:
                return False

            if self.rate_limiter.is_paused:
                await self.rate_limiter.acquire(0)
                if task.file_unique_id in self._cancelled_ids:
                    return False

            if self.config.min_free_space_bytes <= 0:
                return True

            usage = shutil.disk_usage(self.config.download_dir)
            existing_part = self._resumed_bytes_for(
                task.part_path, task.file_unique_id, task.doc.size
            )
            needed = max(0, task.doc.size - existing_part)
            if usage.free - needed >= self.config.min_free_space_bytes:
                return True

            self.rate_limiter.pause()
            logger.warning(
                "飞牛磁盘剩余空间不足（剩余 %s，需 %s，保护红线 %s），已自动暂停下载",
                format_bytes(usage.free),
                format_bytes(needed),
                format_bytes(self.config.min_free_space_bytes),
            )
            await self._ensure_task_status_message(
                task,
                f"⚠️ **飞牛磁盘剩余空间不足，已自动暂停下载**\n"
                f"📄 文件：`{task.final_path.name}`（还需 {format_bytes(needed)}）\n"
                f"💾 当前剩余：{format_bytes(usage.free)} · 保护红线：{format_bytes(self.config.min_free_space_bytes)}\n"
                "清理空间后发送 `/resume` 即可继续，或点击下方取消：",
            )
            # Block until user calls /resume (or task gets cancelled)
            await self.rate_limiter.acquire(0)

    async def _refresh_task_message(self, task: VideoTask) -> None:
        """Refresh Telegram message and Document metadata before an automatic retry."""
        try:
            refreshed = await self._fetch_message_with_cache_refresh(
                task.source_client, int(task.message.chat_id), int(task.message.id)
            )
            extracted = extract_video_document(refreshed) if isinstance(refreshed, Message) else None
            if isinstance(refreshed, Message) and extracted is not None:
                task.message = refreshed
                task.doc = extracted[0]
        except Exception:
            logger.debug("重试前刷新源消息失败，继续沿用已有文档元数据", exc_info=True)

    async def _worker_loop(self, worker_id: int) -> None:
        logger.info("下载工作协程 #%s 已启动", worker_id)
        while True:
            task = await self.queue.get()
            fid = task.file_unique_id
            self._queued_tasks.pop(fid, None)

            if fid in self._cancelled_ids:
                self._cancelled_ids.discard(fid)
                self._in_flight_ids.discard(fid)
                self._release_paths(fid)
                self.queue.task_done()
                continue

            self.active_files[fid] = task.final_path.name
            self._active_tasks[fid] = task
            initial_resumed = self._resumed_bytes_for(task.part_path, fid, task.doc.size)
            self._active_progress[fid] = ActiveProgressState(
                downloaded=initial_resumed,
                total=task.doc.size,
                speed_bps=0.0,
            )

            started_at = time.monotonic()
            last_edit = 0.0
            smoother = SpeedSmoother(initial_resumed, now=started_at)

            async def on_progress(downloaded: int, total: int, speed_bps: float) -> None:
                nonlocal last_edit
                now = time.monotonic()
                total_bytes = total or task.doc.size or 1
                display_speed = smoother.update(downloaded, now=now, fallback_speed=speed_bps)
                self._active_progress[fid] = ActiveProgressState(
                    downloaded=downloaded,
                    total=total_bytes,
                    speed_bps=display_speed,
                )

                if now - last_edit < self.config.progress_interval_sec and downloaded < total_bytes:
                    return
                last_edit = now

                text = self._build_progress_text(
                    task.final_path.name, downloaded, total_bytes, display_speed
                )
                await safe_edit_message(task.status_message, text, buttons=_cancel_buttons(fid))

            dl_task: asyncio.Task[Path] | None = None
            try:
                async def _run_download() -> Path:
                    nonlocal last_edit
                    can_proceed = await self._wait_for_disk_space_and_resume(task)
                    if not can_proceed:
                        raise asyncio.CancelledError

                    resumed_bytes = self._resumed_bytes_for(task.part_path, fid, task.doc.size)
                    smoother.reset_sample(resumed_bytes)
                    self._active_progress[fid] = ActiveProgressState(
                        downloaded=resumed_bytes,
                        total=task.doc.size,
                        speed_bps=0.0,
                    )
                    resume_note = (
                        f"\n♻️ 检测到断点进度：{format_bytes(resumed_bytes)}，继续续传"
                        if resumed_bytes > 0
                        else ""
                    )
                    await self._ensure_task_status_message(
                        task,
                        f"🚀 **开始下载**：`{task.final_path.name}`\n"
                        f"📦 大小：{format_bytes(task.doc.size)}{resume_note}",
                    )

                    max_auto_retries = len(self.AUTO_RETRY_DELAYS)
                    for retry_idx in range(max_auto_retries + 1):
                        try:
                            resolved = await download_video_to_nas(
                                task.source_client,
                                task.message,
                                task.doc,
                                task.part_path,
                                task.final_path,
                                workers=self.config.download_workers,
                                parallel_threshold_bytes=self.config.parallel_threshold_bytes,
                                file_unique_id=fid,
                                on_progress=on_progress,
                                rate_limiter=self.rate_limiter,
                                resume=True,
                                final_path_provider=lambda: task.final_path,
                            )
                            return resolved if isinstance(resolved, Path) else task.final_path
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            if (
                                retry_idx >= max_auto_retries
                                or fid in self._cancelled_ids
                                or self._shutting_down
                            ):
                                raise
                            delay = self.AUTO_RETRY_DELAYS[retry_idx]
                            kept_bytes = self._resumed_bytes_for(task.part_path, fid, task.doc.size)
                            kept_hint = (
                                f"（已保留 {format_bytes(kept_bytes)} 进度）"
                                if kept_bytes > 0
                                else ""
                            )
                            logger.warning(
                                "下载临时中断（%s），%.0f 秒后自动续传重试（%d/%d）：%s",
                                task.final_path.name,
                                delay,
                                retry_idx + 1,
                                max_auto_retries,
                                exc,
                            )
                            await safe_edit_message(
                                task.status_message,
                                f"⚠️ **下载临时中断，{delay:.0f} 秒后自动续传重试（第 {retry_idx + 1}/{max_auto_retries} 次）**\n"
                                f"📄 文件：`{task.final_path.name}`{kept_hint}\n"
                                f"原因：`{exc}`",
                                buttons=_cancel_buttons(fid),
                            )
                            if delay > 0:
                                await asyncio.sleep(delay)
                            if fid in self._cancelled_ids or self._shutting_down:
                                raise asyncio.CancelledError
                            await self._refresh_task_message(task)
                            last_edit = 0.0
                            smoother.reset_sample(
                                self._resumed_bytes_for(task.part_path, fid, task.doc.size)
                            )
                    return task.final_path

                dl_task = asyncio.create_task(_run_download())
                self._active_download_tasks[fid] = dl_task
                resolved_final = await dl_task
                if (
                    resolved_final != task.final_path
                    and resolved_final.exists()
                    and not task.final_path.exists()
                ):
                    os.replace(resolved_final, task.final_path)

                elapsed = max(0.1, time.monotonic() - started_at)
                final_size = task.final_path.stat().st_size
                avg_speed = final_size / elapsed
                await self.db.record_download(
                    file_unique_id=fid,
                    file_name=task.final_path.name,
                    saved_path=str(task.final_path),
                    file_size=final_size,
                )
                await self.db.remove_pending_task(fid)
                await self.db.remove_failed_task(fid)
                done_text = (
                    f"✅ **已保存到飞牛 NAS**\n"
                    f"📄 文件：`{task.final_path.name}`\n"
                    f"📦 大小：{format_bytes(final_size)} · 耗时：{format_duration(elapsed)}（均速 {format_bytes(avg_speed)}/s）\n"
                    f"📁 路径：`{self._display_path(task.final_path)}`"
                )
                edited = await safe_edit_message(task.status_message, done_text, buttons=None)
                if edited:
                    self._remember_completed_card(fid, task.status_message)
                else:
                    try:
                        sent_done = await self.client.send_message(task.reply_chat_id, done_text)
                        self._remember_completed_card(fid, sent_done)
                    except Exception:
                        logger.debug("发送下载完成通知失败（文件已成功保存）", exc_info=True)
            except asyncio.CancelledError:
                if dl_task is not None and not dl_task.done():
                    dl_task.cancel()
                    await asyncio.gather(dl_task, return_exceptions=True)

                if fid in self._cancelled_ids and not self._shutting_down:
                    # Explicit user cancellation: remove temp files and pending queue entry.
                    cleanup_part_files(task.part_path)
                    await self.db.remove_pending_task(fid)
                    await safe_edit_message(
                        task.status_message,
                        f"🚫 **已取消下载**：`{task.final_path.name}`",
                        buttons=None,
                    )
                else:
                    # Graceful container shutdown: keep .part/.meta and pending_tasks for auto-resume!
                    raise
            except Exception as exc:
                logger.exception("下载任务失败: %s", task.final_path.name)
                await self.db.remove_pending_task(fid)
                kept_bytes = self._resumed_bytes_for(task.part_path, fid, task.doc.size)
                kept_note = (
                    f"（已暂留 {format_bytes(kept_bytes)} 断点进度，点下方重试可接着下，或发 `/clean` 清理）"
                    if kept_bytes > 0
                    else "（可点击下方按钮重试）"
                )
                fail_text = (
                    f"❌ **下载失败**：`{task.final_path.name}`\n"
                    f"原因：`{exc}`\n"
                    f"{kept_note}"
                )
                edited = await safe_edit_message(
                    task.status_message, fail_text, buttons=_retry_buttons(fid)
                )
                if not edited:
                    try:
                        task.status_message = await self.client.send_message(
                            task.reply_chat_id, fail_text, buttons=_retry_buttons(fid)
                        )
                    except Exception:
                        logger.debug("发送下载失败通知失败", exc_info=True)
                await self.db.upsert_failed_task(
                    file_unique_id=fid,
                    source_kind=task.source_kind,
                    source_chat_id=int(task.message.chat_id),
                    source_msg_id=int(task.message.id),
                    reply_chat_id=task.reply_chat_id,
                    status_msg_id=int(task.status_message.id) if task.status_message is not None else 0,
                    target_filename=task.final_path.name,
                    subdir=task.subdir,
                    part_path=str(task.part_path),
                    final_path=str(task.final_path),
                    file_size=int(task.doc.size),
                    error_message=str(exc),
                )
            finally:
                self._active_download_tasks.pop(fid, None)
                self._active_tasks.pop(fid, None)
                self._active_progress.pop(fid, None)
                self.active_files.pop(fid, None)
                self._in_flight_ids.discard(fid)
                self._cancelled_ids.discard(fid)
                self._release_paths(fid)
                self.queue.task_done()
