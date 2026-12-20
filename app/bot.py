"""Telethon bot handlers, authorization whitelist, persistent resumable queue, and controls."""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import time
from dataclasses import dataclass
from pathlib import Path

from telethon import Button, TelegramClient, events
from telethon.errors import (
    ChannelPrivateError,
    FloodWaitError,
    MessageNotModifiedError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
)
from telethon.tl.types import (
    Document,
    DocumentAttributeAnimated,
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    Message,
)

from app.config import Config
from app.db import DownloadDB, PendingTaskRecord
from app.downloader import download_video_to_nas
from app.filename import (
    VIDEO_EXTENSIONS,
    allocate_unique_paths,
    build_target_filename,
    format_bytes,
    format_duration,
    sanitize_subdir_name,
)
from app.links import ParsedMessageLink, extract_telegram_links
from app.ratelimit import AsyncRateLimiter, format_speed_limit, parse_speed_limit
from app.resume import cleanup_orphan_parts, cleanup_part_files, matches_part_owner
from app.scheduler import SpeedSchedule, parse_schedule_args

logger = logging.getLogger(__name__)

SPEED_LIMIT_SETTING_KEY = "download_speed_limit_bps"
SPEED_SCHEDULE_SETTING_KEY = "speed_schedule_json"
MIN_SIZE_SETTING_KEY = "filter_min_size_bytes"
MIN_DURATION_SETTING_KEY = "filter_min_duration_sec"
DIR_MODE_SETTING_KEY = "download_dir_mode"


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
    status_message: Message


@dataclass
class LoginState:
    step: str  # "phone" | "code" | "password"
    phone: str = ""
    phone_code_hash: str = ""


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


def _format_user_identity(me: object) -> str:
    username = getattr(me, "username", None)
    first_name = getattr(me, "first_name", None) or "Telegram 用户"
    if username:
        return f"{first_name} (@{username})"
    return f"{first_name} (id={getattr(me, 'id', '?')})"


def _cancel_buttons(file_unique_id: str) -> list[list[Button]]:
    return [[Button.inline("❌ 取消下载", data=f"cancel:{file_unique_id}".encode("utf-8"))]]


def _parse_size_threshold(raw: str) -> int:
    """Parse a human-readable size threshold (e.g. '5M', '500K', '0')."""
    text = raw.strip().lower()
    if text in {"0", "off", "none", "关闭", "无"}:
        return 0
    # Reuse speed parser semantics for K/M/G/B (bare number -> MB)
    return parse_speed_limit(raw)


class VideoBotService:
    """Manages Telegram event handlers, optional userbot session, resumable queue, and scheduler."""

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

        self.queue: asyncio.Queue[VideoTask] = asyncio.Queue()
        self.active_files: dict[str, str] = {}
        self._active_download_tasks: dict[str, asyncio.Task[None]] = {}
        self._queued_tasks: dict[str, VideoTask] = {}
        self._in_flight_ids: set[str] = set()
        self._cancelled_ids: set[str] = set()
        self._login_states: dict[int, LoginState] = {}
        self._workers: list[asyncio.Task[None]] = []
        self._scheduler_task: asyncio.Task[None] | None = None
        self._last_schedule_window: bool | None = None
        self._shutting_down = False

    def register_handlers(self) -> None:
        @self.client.on(events.NewMessage(incoming=True))
        async def on_message(event: events.NewMessage.Event) -> None:
            sender_id = event.sender_id
            if sender_id not in self.config.allowed_user_ids:
                logger.warning("忽略未授权用户消息: sender_id=%s", sender_id)
                return

            text = (event.raw_text or "").strip()
            if text.startswith("/"):
                await self._handle_command(event, text)
                return

            if sender_id in self._login_states:
                await self._handle_login_input(event, sender_id, text)
                return

            extracted = extract_video_document(event.message)
            if extracted is not None:
                await self._enqueue_video(
                    event,
                    event.message,
                    self.client,
                    "bot",
                    extracted,
                )
                return

            links = extract_telegram_links(text)
            if links:
                await self._handle_links(event, links)

        @self.client.on(events.CallbackQuery())
        async def on_callback(event: events.CallbackQuery.Event) -> None:
            if event.sender_id not in self.config.allowed_user_ids:
                await event.answer("无权操作", alert=True)
                return
            data = (event.data or b"").decode("utf-8", errors="ignore")
            if data.startswith("cancel:"):
                fid = data.split(":", 1)[1]
                cancelled = await self._cancel_task(fid)
                if cancelled:
                    await event.answer("已取消该下载任务")
                else:
                    await event.answer("任务已完成或不存在")

    def start_workers(self) -> None:
        self._shutting_down = False
        self._workers = [
            asyncio.create_task(self._worker_loop(idx + 1), name=f"dl-worker-{idx + 1}")
            for idx in range(self.config.max_concurrent_downloads)
        ]
        self._scheduler_task = asyncio.create_task(self._schedule_loop(), name="speed-scheduler")

    async def stop_workers(self) -> None:
        self._shutting_down = True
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
            user_client = await self._ensure_user_connected()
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
        existing_size = part_path.stat().st_size if part_path.exists() else 0
        resume_hint = f"（已保留 {format_bytes(existing_size)} 进度）" if existing_size > 0 else ""

        status_msg = await self.client.get_messages(rec.reply_chat_id, ids=rec.status_msg_id)
        if not isinstance(status_msg, Message):
            status_msg = await self.client.send_message(
                rec.reply_chat_id,
                f"♻️ **重启后自动恢复下载**：`{final_path.name}`{resume_hint}\n"
                f"📦 大小：{format_bytes(doc.size)}",
                buttons=_cancel_buttons(rec.file_unique_id),
            )
            await self.db.upsert_pending_task(
                file_unique_id=rec.file_unique_id,
                source_kind=rec.source_kind,
                source_chat_id=rec.source_chat_id,
                source_msg_id=rec.source_msg_id,
                reply_chat_id=rec.reply_chat_id,
                status_msg_id=status_msg.id,
                target_filename=rec.target_filename,
                subdir=rec.subdir,
                part_path=str(part_path),
                final_path=str(final_path),
                file_size=doc.size,
            )
        else:
            try:
                await status_msg.edit(
                    f"♻️ **重启后自动恢复排队**：`{final_path.name}`{resume_hint}\n"
                    f"📦 大小：{format_bytes(doc.size)}",
                    buttons=_cancel_buttons(rec.file_unique_id),
                )
            except Exception:
                pass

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
            status_message=status_msg,
        )
        self._in_flight_ids.add(rec.file_unique_id)
        self._queued_tasks[rec.file_unique_id] = task
        await self.queue.put(task)
        return True

    async def _schedule_loop(self) -> None:
        """Periodically apply time-window speed schedule on window boundary transitions."""
        while True:
            try:
                await self._apply_schedule_if_needed(force=False)
                await asyncio.sleep(15)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("定时限速检查异常", exc_info=True)
                await asyncio.sleep(30)

    async def _apply_schedule_if_needed(self, *, force: bool) -> None:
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

    def _dir_mode_summary(self) -> str:
        if self.dir_mode == "channel":
            return "按来源频道/群组自动建子目录"
        if self.dir_mode.startswith("custom:"):
            sub = self.dir_mode.split(":", 1)[1]
            return f"固定子目录 `{sub}`"
        return "平铺根目录"

    def _filter_summary(self) -> str:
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

    async def _ensure_user_connected(self) -> TelegramClient:
        if self.user_client is None:
            raise RuntimeError("当前未初始化个人账号会话客户端")
        if not self.user_client.is_connected():
            await self.user_client.connect()
        return self.user_client

    async def _get_user_status_text(self) -> str:
        if self.user_client is None:
            return "未启用"
        try:
            user_client = await self._ensure_user_connected()
            if not await user_client.is_user_authorized():
                return "未登录（发送 `/login` 绑定后可解析禁止转发链接）"
            me = await user_client.get_me()
            return f"已登录：{_format_user_identity(me)}"
        except Exception as exc:
            return f"状态异常（{exc}）"

    async def _cancel_task(self, file_unique_id: str) -> bool:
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
            cleanup_part_files(queued.part_path)
            await self.db.remove_pending_task(file_unique_id)
            try:
                await queued.status_message.edit(
                    f"🚫 **已取消排队**：`{queued.final_path.name}`",
                    buttons=None,
                )
            except Exception:
                pass

        return found

    async def _cancel_all_tasks(self) -> int:
        fids = list(set(self._active_download_tasks.keys()) | set(self._queued_tasks.keys()))
        count = 0
        for fid in fids:
            if await self._cancel_task(fid):
                count += 1
        await self.db.clear_pending_tasks()
        return count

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
        candidate_final = target_dir / target_name
        candidate_part = candidate_final.with_name(f"{candidate_final.name}.part")
        if not candidate_final.exists() and matches_part_owner(
            candidate_part, file_unique_id=file_unique_id, file_size=doc.size
        ):
            part_path, final_path = candidate_part, candidate_final
        else:
            part_path, final_path = allocate_unique_paths(target_dir, target_name)

        self._cancelled_ids.discard(file_unique_id)
        self._in_flight_ids.add(file_unique_id)
        queue_pos = self.queue.qsize() + len(self.active_files) + 1
        pause_hint = "\n⏸️ 当前处于暂停状态，发 `/resume` 后开始下载。" if self.rate_limiter.is_paused else ""
        subdir_hint = f"\n📂 目录：`{subdir}`" if subdir else ""
        status_msg = await event.reply(
            f"⏳ 已加入下载队列（第 {queue_pos} 位）：\n"
            f"📄 文件：`{final_path.name}`{subdir_hint}\n"
            f"📦 大小：{format_bytes(doc.size)}{pause_hint}",
            buttons=_cancel_buttons(file_unique_id),
        )

        await self.db.upsert_pending_task(
            file_unique_id=file_unique_id,
            source_kind=source_kind,
            source_chat_id=int(target_message.chat_id),
            source_msg_id=int(target_message.id),
            reply_chat_id=int(status_msg.chat_id),
            status_msg_id=int(status_msg.id),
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
            status_message=status_msg,
        )
        self._queued_tasks[file_unique_id] = task
        await self.queue.put(task)
        return "queued"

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
            user_client = await self._ensure_user_connected()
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
            for msg in messages:
                gid = getattr(msg, "grouped_id", None)
                cap = (getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "").strip()
                if gid and cap and gid not in group_captions:
                    group_captions[gid] = cap

            is_batch = link.is_range or len(messages) > 1
            queued_cnt = 0
            filtered_cnt = 0
            dup_cnt = 0

            for msg in messages:
                extracted = extract_video_document(msg)
                if extracted is None:
                    continue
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
                )
                if outcome == "queued":
                    queued_cnt += 1
                elif outcome == "filtered":
                    filtered_cnt += 1
                elif outcome == "duplicate":
                    dup_cnt += 1

            total_videos = queued_cnt + filtered_cnt + dup_cnt
            if total_videos == 0:
                await event.reply(f"ℹ️ 链接 `{link.raw_url}` 中没有检测到可下载的视频。")
            elif is_batch and (filtered_cnt > 0 or dup_cnt > 0 or link.is_range):
                summary_parts = [f"入队 {queued_cnt} 个"]
                if dup_cnt:
                    summary_parts.append(f"跳过重复 {dup_cnt} 个")
                if filtered_cnt:
                    summary_parts.append(f"按过滤跳过 {filtered_cnt} 个")
                await event.reply(f"📦 批量链接 `{link.raw_url}` 处理完成：{'，'.join(summary_parts)}。")

    async def _handle_login_input(
        self, event: events.NewMessage.Event, sender_id: int, text: str
    ) -> None:
        state = self._login_states.get(sender_id)
        if state is None:
            return

        try:
            user_client = await self._ensure_user_connected()
        except Exception as exc:
            self._login_states.pop(sender_id, None)
            await event.reply(f"❌ 连接 Telegram 失败，已取消登录：`{exc}`")
            return

        if state.step == "phone":
            phone = "".join(ch for ch in text if ch.isdigit() or ch == "+")
            if not phone or len(phone) < 7:
                await event.reply("⚠️ 手机号格式不对，请带国家区号重新输入（例如 `+8613800138000`），或发送 `/cancel` 取消。")
                return
            try:
                sent = await user_client.send_code_request(phone)
            except PhoneNumberInvalidError:
                await event.reply("⚠️ 手机号无效，请检查区号后重试，或发送 `/cancel` 取消。")
                return
            except FloodWaitError as exc:
                self._login_states.pop(sender_id, None)
                await event.reply(f"⏳ 触发 Telegram 发送频率限制，请等待 {exc.seconds} 秒后再发 `/login`。")
                return
            except Exception as exc:
                self._login_states.pop(sender_id, None)
                await event.reply(f"❌ 发送验证码失败：`{exc}`")
                return

            self._login_states[sender_id] = LoginState(
                step="code",
                phone=phone,
                phone_code_hash=sent.phone_code_hash,
            )
            await event.reply(
                "📩 验证码已发送到你的 Telegram 客户端。\n"
                "⚠️ **重要提示**：直接在 Telegram 聊天里发纯数字验证码可能会被官方判定为泄漏而立即失效，"
                "请**加上字母前缀或空格**回复，例如 `c 12345`（我会自动提取数字）。"
            )
            return

        if state.step == "code":
            code = "".join(ch for ch in text if ch.isdigit())
            if not code:
                await event.reply("⚠️ 没有识别到数字验证码，请像 `c 12345` 这样重新发送，或 `/cancel` 取消。")
                return
            try:
                await user_client.sign_in(
                    phone=state.phone,
                    code=code,
                    phone_code_hash=state.phone_code_hash,
                )
            except SessionPasswordNeededError:
                self._login_states[sender_id] = LoginState(step="password", phone=state.phone)
                await event.reply(
                    "🔐 你的账号开启了两步验证（2FA），请回复你的云密码（验证完成后请自行把密码消息删掉，或发送 `/cancel` 取消）："
                )
                return
            except PhoneCodeInvalidError:
                await event.reply("⚠️ 验证码不正确，请核对后加上前缀再试一次（例如 `c 12345`）。")
                return
            except PhoneCodeExpiredError:
                self._login_states.pop(sender_id, None)
                await event.reply("⚠️ 验证码已过期，请重新发送 `/login` 获取新验证码。")
                return
            except FloodWaitError as exc:
                self._login_states.pop(sender_id, None)
                await event.reply(f"⏳ 触发 Telegram 频率限制，请等待 {exc.seconds} 秒后再试。")
                return
            except Exception as exc:
                self._login_states.pop(sender_id, None)
                await event.reply(f"❌ 登录失败：`{exc}`")
                return

            self._login_states.pop(sender_id, None)
            me = await user_client.get_me()
            await event.reply(
                f"✅ **个人账号登录成功**：{_format_user_identity(me)}\n"
                "现在遇到禁止转发的视频，直接「复制消息链接」发给我就能高速存进飞牛 NAS！"
            )
            return

        if state.step == "password":
            try:
                await user_client.sign_in(password=text)
            except PasswordHashInvalidError:
                await event.reply("⚠️ 两步验证密码不正确，请重新输入或发送 `/cancel` 取消。")
                return
            except Exception as exc:
                self._login_states.pop(sender_id, None)
                await event.reply(f"❌ 两步验证失败：`{exc}`")
                return

            self._login_states.pop(sender_id, None)
            me = await user_client.get_me()
            await event.reply(
                f"✅ **个人账号登录成功**：{_format_user_identity(me)}\n"
                "建议顺手把上面那条两步验证密码消息删掉。现在可以直接发禁止转发的视频链接给我了！"
            )

    async def _handle_command(self, event: events.NewMessage.Event, text: str) -> None:
        parts = text.split(maxsplit=1)
        cmd = parts[0].split("@")[0].lower()
        arg = parts[1].strip() if len(parts) > 1 else ""
        sender_id = event.sender_id

        if cmd == "/cancel":
            if self._login_states.pop(sender_id, None) is not None:
                await event.reply("❎ 已取消当前个人账号登录流程。")
            else:
                await event.reply("当前没有进行中的登录流程。如需取消下载，请点击进度消息下的 `❌ 取消下载` 按钮或发 `/cancel_all`。")
            return

        if cmd == "/cancel_all":
            count = await self._cancel_all_tasks()
            await event.reply(f"🛑 已取消全部下载与排队任务（共 {count} 个），临时文件已清理。")
            return

        if cmd == "/pause":
            if self.rate_limiter.is_paused:
                await event.reply("⏸️ 当前已经处于暂停状态，发送 `/resume` 恢复下载。")
            else:
                self.rate_limiter.pause()
                await event.reply("⏸️ **已暂停所有下载任务**（已下分片全部保留，发送 `/resume` 随时继续）。")
            return

        if cmd == "/resume":
            if not self.rate_limiter.is_paused:
                await event.reply("▶️ 当前没有处于暂停状态。")
            else:
                self.rate_limiter.resume()
                await event.reply("▶️ **已恢复下载任务！**")
            return

        if cmd == "/clean":
            pending_records = await self.db.list_pending_tasks()
            keep_parts = {Path(r.part_path) for r in pending_records}
            for task in self._queued_tasks.values():
                keep_parts.add(task.part_path)
            deleted_cnt, freed = cleanup_orphan_parts(self.config.download_dir, keep_parts)
            if deleted_cnt == 0:
                await event.reply("✨ 没有发现孤儿 `.part` 残留文件（正在下载或待续传的任务文件已受保护）。")
            else:
                await event.reply(
                    f"🧹 **残留清理完成**：共删除 `{deleted_cnt}` 个孤儿临时文件，释放 `{format_bytes(freed)}` 空间。"
                )
            return

        if cmd == "/login":
            if self.user_client is None:
                await event.reply("⚠️ 当前未配置个人账号会话客户端。")
                return
            try:
                user_client = await self._ensure_user_connected()
                if await user_client.is_user_authorized():
                    me = await user_client.get_me()
                    await event.reply(
                        f"✅ 个人账号已登录：{_format_user_identity(me)}\n"
                        "如需解绑或换号，请先发送 `/logout`。"
                    )
                    return
            except Exception as exc:
                await event.reply(f"❌ 连接 Telegram 失败：`{exc}`")
                return

            self._login_states[sender_id] = LoginState(step="phone")
            await event.reply(
                "📱 **绑定个人账号会话（用于下载禁止转发的视频链接）**\n"
                "请回复你的 Telegram 手机号（需带国家区号，例如 `+8613800138000`），或发送 `/cancel` 取消："
            )
            return

        if cmd == "/logout":
            self._login_states.pop(sender_id, None)
            if self.user_client is None:
                await event.reply("当前没有个人账号会话。")
                return
            try:
                user_client = await self._ensure_user_connected()
                if await user_client.is_user_authorized():
                    await user_client.log_out()
                    await user_client.connect()
                    await event.reply("✅ 已退出并清理个人账号会话。之后转发功能不受影响，需要时可再 `/login`。")
                else:
                    await event.reply("当前本来就未登录个人账号会话。")
            except Exception as exc:
                await event.reply(f"❌ 退出登录失败：`{exc}`")
            return

        if cmd == "/limit":
            if not arg:
                current_text = format_speed_limit(self.rate_limiter.limit_bps)
                sched_text = self.speed_schedule.format_summary() if self.speed_schedule else "未启用"
                await event.reply(
                    f"🚦 **当前全局下载限速**：`{current_text}`\n"
                    f"⏰ **定时限速规则**：{sched_text}\n\n"
                    "调整方式（立即生效且重启后保持）：\n"
                    "• `/limit 5M` 或 `/limit 5MB` - 限制总速度为 5 MB/s\n"
                    "• `/limit 800K` - 限制总速度为 800 KB/s\n"
                    "• `/limit 20Mbps` - 按宽带兆数限制（约 2.38 MB/s）\n"
                    "• `/limit 0` - 取消限速，恢复全速下载"
                )
                return

            try:
                new_limit_bps = parse_speed_limit(arg)
            except ValueError as exc:
                await event.reply(
                    f"⚠️ {exc}\n\n"
                    "可用示例：`/limit 5M`、`/limit 2.5MB`、`/limit 800K`、`/limit 20Mbps`、`/limit 0`"
                )
                return

            self.rate_limiter.set_limit(new_limit_bps)
            await self.db.set_setting(SPEED_LIMIT_SETTING_KEY, str(new_limit_bps))
            logger.info("全局下载限速已调整为：%s", format_speed_limit(new_limit_bps))
            if new_limit_bps == 0:
                await event.reply(
                    "✅ **已取消全局下载限速**，当前恢复全速下载。\n"
                    "（正在进行的任务已实时生效，重启容器后也会保持）"
                )
            else:
                await event.reply(
                    f"✅ **全局下载限速已设为**：`{format_speed_limit(new_limit_bps)}`\n"
                    "所有并发任务与分片共享该总上限，正在进行的下载已实时生效，重启容器后也会保持。"
                )
            return

        if cmd == "/schedule":
            if not arg:
                sched_text = self.speed_schedule.format_summary() if self.speed_schedule else "未启用"
                await event.reply(
                    f"⏰ **当前分时段自动限速**：{sched_text}\n\n"
                    "设置方式（支持跨午夜，如晚上限速、半夜自动全速）：\n"
                    "• `/schedule 20:00-01:00 2M` - 20:00~01:00 限速 2M，其余时段不限速\n"
                    "• `/schedule 19:00-23:30 2M 10M` - 高峰 2M，其余时段 10M\n"
                    "• `/schedule off` - 关闭定时限速"
                )
                return

            if arg.lower() in {"off", "none", "disable", "关闭", "取消"}:
                self.speed_schedule = None
                self._last_schedule_window = None
                await self.db.delete_setting(SPEED_SCHEDULE_SETTING_KEY)
                await event.reply("✅ 已关闭分时段自动限速（当前手动 `/limit` 设置保持不变）。")
                return

            try:
                new_schedule = parse_schedule_args(arg)
            except ValueError as exc:
                await event.reply(f"⚠️ {exc}")
                return

            self.speed_schedule = new_schedule
            await self.db.set_setting(SPEED_SCHEDULE_SETTING_KEY, new_schedule.to_json())
            await self._apply_schedule_if_needed(force=True)
            await event.reply(
                f"✅ **分时段自动限速已启用**：\n{new_schedule.format_summary()}\n"
                f"当前已立即应用：`{format_speed_limit(self.rate_limiter.limit_bps)}`"
            )
            return

        if cmd == "/filter":
            if not arg:
                await event.reply(
                    f"🧹 **当前小视频/广告过滤规则**：{self._filter_summary()}\n\n"
                    "调整方式（重启后保持）：\n"
                    "• `/filter size 5M` - 跳过小于 5 MB 的视频（设为 `0` 关闭）\n"
                    "• `/filter duration 15` - 跳过短于 15 秒的视频（设为 `0` 关闭）\n"
                    "• `/filter off` - 关闭全部过滤规则"
                )
                return

            if arg.lower() in {"off", "none", "关闭", "取消"}:
                self.min_video_size_bytes = 0
                self.min_video_duration_sec = 0
                await self.db.set_setting(MIN_SIZE_SETTING_KEY, "0")
                await self.db.set_setting(MIN_DURATION_SETTING_KEY, "0")
                await event.reply("✅ 已关闭全部视频过滤规则，将下载所有转发/链接视频。")
                return

            sub_parts = arg.split(maxsplit=1)
            if len(sub_parts) != 2:
                await event.reply("⚠️ 用法：`/filter size 5M`、`/filter duration 15` 或 `/filter off`")
                return
            field, val = sub_parts[0].lower(), sub_parts[1].strip()
            if field in {"size", "体积", "大小"}:
                try:
                    size_bytes = _parse_size_threshold(val)
                except ValueError as exc:
                    await event.reply(f"⚠️ {exc}")
                    return
                self.min_video_size_bytes = size_bytes
                await self.db.set_setting(MIN_SIZE_SETTING_KEY, str(size_bytes))
                await event.reply(f"✅ 已更新过滤规则：{self._filter_summary()}")
                return
            if field in {"duration", "dur", "time", "时长"}:
                try:
                    sec = int(val)
                    if sec < 0:
                        raise ValueError
                except ValueError:
                    await event.reply("⚠️ 时长请输入非负整数（单位：秒），例如 `/filter duration 15` 或 `/filter duration 0`。")
                    return
                self.min_video_duration_sec = sec
                await self.db.set_setting(MIN_DURATION_SETTING_KEY, str(sec))
                await event.reply(f"✅ 已更新过滤规则：{self._filter_summary()}")
                return

            await event.reply("⚠️ 仅支持 `size`（体积）或 `duration`（时长），例如 `/filter size 5M`。")
            return

        if cmd == "/dir":
            if not arg:
                await event.reply(
                    f"📂 **当前保存目录模式**：{self._dir_mode_summary()}\n"
                    f"📁 根目录：`{self.display_dir}`\n\n"
                    "切换方式（对后续新任务生效，重启后保持）：\n"
                    "• `/dir flat` - 平铺保存在根目录\n"
                    "• `/dir channel` - 按来源频道/群组名自动建子文件夹\n"
                    "• `/dir 动漫` - 保存到指定子目录（例如 `动漫`）"
                )
                return

            low = arg.lower()
            if low in {"flat", "root", "off", "平铺", "根目录"}:
                self.dir_mode = "flat"
            elif low in {"channel", "auto", "频道", "自动"}:
                self.dir_mode = "channel"
            else:
                safe_sub = sanitize_subdir_name(arg)
                self.dir_mode = f"custom:{safe_sub}"

            await self.db.set_setting(DIR_MODE_SETTING_KEY, self.dir_mode)
            await event.reply(f"✅ 保存目录模式已切换为：**{self._dir_mode_summary()}**")
            return

        if cmd in {"/start", "/help"}:
            user_status = await self._get_user_status_text()
            limit_text = format_speed_limit(self.rate_limiter.limit_bps)
            sched_text = self.speed_schedule.format_summary() if self.speed_schedule else "未启用"
            await event.reply(
                "🎬 **飞牛 NAS 视频自动下载 Bot 已就绪**\n\n"
                "• **普通视频**：直接转发给我（支持 2GB~4GB、断点续传、配文自动命名）\n"
                "• **禁止转发的视频**：发单条链接或区间链接（如 `https://t.me/c/.../100-115`）\n\n"
                f"📁 保存模式：{self._dir_mode_summary()}（`{self.display_dir}`）\n"
                f"🌐 代理通道：`{self.config.proxy_summary}`\n"
                f"⚙️ 并发任务：{self.config.max_concurrent_downloads} · 单片连接：{self.config.download_workers}\n"
                f"🚦 全局限速：{limit_text}\n"
                f"⏰ 定时限速：{sched_text}\n"
                f"🧹 视频过滤：{self._filter_summary()}\n"
                f"👤 个人会话：{user_status}\n\n"
                "常用命令：\n"
                "• `/limit [速度]` - 实时限速（如 `/limit 5M`、`/limit 0`）\n"
                "• `/schedule [时段 速度]` - 分时段自动切速（如 `/schedule 20:00-01:00 2M`）\n"
                "• `/pause` / `/resume` / `/cancel_all` - 暂停、恢复或清空全部任务\n"
                "• `/dir [flat|channel|名称]` - 切换平铺或子目录归类\n"
                "• `/filter [size|duration|off]` - 过滤小体积/短时长广告视频\n"
                "• `/clean` - 清理孤儿 `.part` 残留文件\n"
                "• `/login` / `/logout` - 个人账号会话管理\n"
                "• `/status` / `/recent` - 查看运行状态与下载记录"
            )
            return

        if cmd == "/status":
            total_count, total_bytes = await self.db.get_summary()
            usage = shutil.disk_usage(self.config.download_dir)
            user_status = await self._get_user_status_text()
            limit_text = format_speed_limit(self.rate_limiter.limit_bps)
            sched_text = self.speed_schedule.format_summary() if self.speed_schedule else "未启用"
            run_state = "⏸️ 已暂停" if self.rate_limiter.is_paused else "▶️ 运行中"
            min_free_text = (
                format_bytes(self.config.min_free_space_bytes)
                if self.config.min_free_space_bytes > 0
                else "未开启"
            )
            active_lines = "\n".join(
                f"  • `{name}`" for name in self.active_files.values()
            ) or "  （暂无）"
            await event.reply(
                "📊 **运行状态**\n"
                f"• 队列状态：{run_state}\n"
                f"• 个人会话：{user_status}\n"
                f"• 全局限速：{limit_text}\n"
                f"• 定时限速：{sched_text}\n"
                f"• 保存模式：{self._dir_mode_summary()}\n"
                f"• 过滤规则：{self._filter_summary()}\n"
                f"• 正在下载（{len(self.active_files)}）：\n{active_lines}\n"
                f"• 排队等待：{self.queue.qsize()} 个\n"
                f"• 累计已下载：{total_count} 个（{format_bytes(total_bytes)}）\n"
                f"• 存储空间剩余：{format_bytes(usage.free)} / {format_bytes(usage.total)}（保护阈值 {min_free_text}）"
            )
            return

        if cmd == "/recent":
            records = await self.db.list_recent(10)
            if not records:
                await event.reply("📭 还没有下载记录，转发一个视频或发个消息链接试试吧。")
                return
            lines = [
                f"{idx}. `{rec.file_name}` ({format_bytes(rec.file_size)}) · {rec.downloaded_at}"
                for idx, rec in enumerate(records, start=1)
            ]
            await event.reply("🕘 **最近下载记录**\n" + "\n".join(lines))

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
            existing_part = task.part_path.stat().st_size if task.part_path.exists() else 0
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
            try:
                await task.status_message.edit(
                    f"⚠️ **飞牛磁盘剩余空间不足，已自动暂停下载**\n"
                    f"📄 文件：`{task.final_path.name}`（还需 {format_bytes(needed)}）\n"
                    f"💾 当前剩余：{format_bytes(usage.free)} · 保护红线：{format_bytes(self.config.min_free_space_bytes)}\n"
                    "清理空间后发送 `/resume` 即可继续，或点击下方取消：",
                    buttons=_cancel_buttons(task.file_unique_id),
                )
            except Exception:
                pass
            # Block until user calls /resume (or task gets cancelled)
            await self.rate_limiter.acquire(0)

    async def _worker_loop(self, worker_id: int) -> None:
        logger.info("下载工作协程 #%s 已启动", worker_id)
        while True:
            task = await self.queue.get()
            fid = task.file_unique_id
            self._queued_tasks.pop(fid, None)

            if fid in self._cancelled_ids:
                self._cancelled_ids.discard(fid)
                self._in_flight_ids.discard(fid)
                self.queue.task_done()
                continue

            self.active_files[fid] = task.final_path.name
            started_at = time.monotonic()
            last_edit = 0.0
            prev_sample_time = started_at
            prev_sample_bytes = task.part_path.stat().st_size if task.part_path.exists() else 0

            async def on_progress(downloaded: int, total: int, speed_bps: float) -> None:
                nonlocal last_edit, prev_sample_time, prev_sample_bytes
                now = time.monotonic()
                if now - last_edit < self.config.progress_interval_sec and downloaded < total:
                    return
                last_edit = now

                delta_time = now - prev_sample_time
                delta_bytes = max(0, downloaded - prev_sample_bytes)
                if delta_time >= 0.5 and delta_bytes > 0:
                    display_speed = delta_bytes / delta_time
                else:
                    display_speed = speed_bps
                prev_sample_time = now
                prev_sample_bytes = downloaded

                total_bytes = total or task.doc.size or 1
                ratio = downloaded / total_bytes
                remaining = max(0, total_bytes - downloaded)
                eta = format_duration(remaining / display_speed) if display_speed > 0 else "--:--"
                limit_hint = (
                    f"（限速 {format_speed_limit(self.rate_limiter.limit_bps, include_mbps=False)}）"
                    if self.rate_limiter.is_limited
                    else ""
                )
                pause_prefix = "⏸️ **已暂停**" if self.rate_limiter.is_paused else "⏬ **正在下载**"
                text = (
                    f"{pause_prefix}：`{task.final_path.name}`\n"
                    f"{_render_progress_bar(ratio)} {ratio * 100:.1f}%\n"
                    f"📦 {format_bytes(downloaded)} / {format_bytes(total_bytes)}\n"
                    f"🚀 速度：{format_bytes(display_speed)}/s{limit_hint} · 剩余：{eta}"
                )
                try:
                    await task.status_message.edit(text, buttons=_cancel_buttons(fid))
                except MessageNotModifiedError:
                    pass
                except Exception:
                    logger.debug("刷新进度消息失败", exc_info=True)

            dl_task: asyncio.Task[None] | None = None
            try:
                async def _run_download() -> None:
                    can_proceed = await self._wait_for_disk_space_and_resume(task)
                    if not can_proceed:
                        raise asyncio.CancelledError

                    resumed_bytes = task.part_path.stat().st_size if task.part_path.exists() else 0
                    resume_note = (
                        f"\n♻️ 检测到断点进度：{format_bytes(resumed_bytes)}，继续续传"
                        if resumed_bytes > 0
                        else ""
                    )
                    await task.status_message.edit(
                        f"🚀 **开始下载**：`{task.final_path.name}`\n"
                        f"📦 大小：{format_bytes(task.doc.size)}{resume_note}",
                        buttons=_cancel_buttons(fid),
                    )

                    await download_video_to_nas(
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
                    )

                dl_task = asyncio.create_task(_run_download())
                self._active_download_tasks[fid] = dl_task
                await dl_task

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
                await task.status_message.edit(
                    f"✅ **已保存到飞牛 NAS**\n"
                    f"📄 文件：`{task.final_path.name}`\n"
                    f"📦 大小：{format_bytes(final_size)} · 耗时：{format_duration(elapsed)}（均速 {format_bytes(avg_speed)}/s）\n"
                    f"📁 路径：`{self._display_path(task.final_path)}`",
                    buttons=None,
                )
            except asyncio.CancelledError:
                if dl_task is not None and not dl_task.done():
                    dl_task.cancel()
                    await asyncio.gather(dl_task, return_exceptions=True)

                if fid in self._cancelled_ids and not self._shutting_down:
                    # Explicit user cancellation: remove temp files and pending queue entry.
                    cleanup_part_files(task.part_path)
                    await self.db.remove_pending_task(fid)
                    try:
                        await task.status_message.edit(
                            f"🚫 **已取消下载**：`{task.final_path.name}`",
                            buttons=None,
                        )
                    except Exception:
                        pass
                else:
                    # Graceful container shutdown: keep .part/.meta and pending_tasks for auto-resume!
                    raise
            except Exception as exc:
                logger.exception("下载任务失败: %s", task.final_path.name)
                await self.db.remove_pending_task(fid)
                try:
                    await task.status_message.edit(
                        f"❌ **下载失败**：`{task.final_path.name}`\n"
                        f"原因：`{exc}`\n"
                        "（已下部分分片已暂留，如需清理可发送 `/clean`）",
                        buttons=None,
                    )
                except Exception:
                    pass
            finally:
                self._active_download_tasks.pop(fid, None)
                self.active_files.pop(fid, None)
                self._in_flight_ids.discard(fid)
                self._cancelled_ids.discard(fid)
                self.queue.task_done()
