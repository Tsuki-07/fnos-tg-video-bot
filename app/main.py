"""Application entry point."""

from __future__ import annotations

import asyncio
import logging
import signal
import sys

from telethon import TelegramClient

from app.bot import (
    DIR_MODE_SETTING_KEY,
    MIN_DURATION_SETTING_KEY,
    MIN_SIZE_SETTING_KEY,
    SPEED_LIMIT_SETTING_KEY,
    SPEED_SCHEDULE_SETTING_KEY,
    VideoBotService,
)
from app.config import Config, load_config
from app.db import DownloadDB
from app.ratelimit import AsyncRateLimiter, format_speed_limit
from app.scheduler import SpeedSchedule

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


async def _connect_with_retry(client: TelegramClient, config: Config, stop_event: asyncio.Event) -> bool:
    """Connect Bot via MTProto, waiting patiently if the proxy is not ready yet."""
    while not stop_event.is_set():
        try:
            logger.info("正在连接 Telegram（代理：%s）...", config.proxy_summary)
            await client.start(bot_token=config.bot_token)
            return True
        except Exception as exc:
            logger.warning(
                "连接 Telegram 失败（%s）。若刚启动容器，请检查代理容器是否已就绪，10 秒后重试...",
                exc,
            )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=10)
            except asyncio.TimeoutError:
                continue
    return False


async def _init_user_client(user_client: TelegramClient) -> None:
    """Connect optional personal Userbot session without blocking on interactive stdin."""
    try:
        await user_client.connect()
        if await user_client.is_user_authorized():
            me = await user_client.get_me()
            logger.info("个人账号会话已就绪：@%s (id=%s)", getattr(me, "username", None) or me.first_name, me.id)
        else:
            logger.info("个人账号会话尚未登录（转发视频可正常使用；如需拉取禁止转发链接，请在 Bot 中发送 /login）")
    except Exception as exc:
        logger.warning("初始化个人账号会话连接失败（后续发送 /login 时会重连）：%s", exc)


async def _load_int_setting(db: DownloadDB, key: str, default: int) -> int:
    raw = await db.get_setting(key)
    if raw is None:
        return default
    try:
        val = int(raw)
        if val >= 0:
            return val
    except ValueError:
        logger.warning("忽略无效的持久化配置 %s=%r", key, raw)
    return default


async def _run() -> None:
    config = load_config()
    config.data_dir.mkdir(parents=True, exist_ok=True)
    config.download_dir.mkdir(parents=True, exist_ok=True)

    # Suppress Telethon idle reconnect log spam while keeping app logs at INFO.
    telethon_level = getattr(logging, config.telethon_log_level, logging.ERROR)
    logging.getLogger("telethon").setLevel(telethon_level)
    logging.getLogger("telethon.network").setLevel(telethon_level)

    db = DownloadDB(config.data_dir / "tgbot.db")
    await db.init()

    initial_limit_bps = await _load_int_setting(
        db, SPEED_LIMIT_SETTING_KEY, config.download_speed_limit_bps
    )
    min_size_bytes = await _load_int_setting(
        db, MIN_SIZE_SETTING_KEY, config.min_video_size_bytes
    )
    min_duration_sec = await _load_int_setting(
        db, MIN_DURATION_SETTING_KEY, config.min_video_duration_sec
    )
    dir_mode = (await db.get_setting(DIR_MODE_SETTING_KEY)) or "flat"

    speed_schedule: SpeedSchedule | None = None
    saved_sched_raw = await db.get_setting(SPEED_SCHEDULE_SETTING_KEY)
    if saved_sched_raw:
        speed_schedule = SpeedSchedule.from_json(saved_sched_raw)
        if speed_schedule is not None and speed_schedule.enabled:
            initial_limit_bps = speed_schedule.target_limit_bps()

    rate_limiter = AsyncRateLimiter(initial_limit_bps)

    session_path = str(config.data_dir / "bot_session")
    client = TelegramClient(
        session_path,
        config.api_id,
        config.api_hash,
        proxy=config.telethon_proxy,
        connection_retries=10,
        retry_delay=3,
    )
    user_session_path = str(config.data_dir / "user_session")
    user_client = TelegramClient(
        user_session_path,
        config.api_id,
        config.api_hash,
        proxy=config.telethon_proxy,
        connection_retries=10,
        retry_delay=3,
    )

    service = VideoBotService(
        client,
        config,
        db,
        user_client=user_client,
        rate_limiter=rate_limiter,
        speed_schedule=speed_schedule,
        min_video_size_bytes=min_size_bytes,
        min_video_duration_sec=min_duration_sec,
        dir_mode=dir_mode,
    )
    service.register_handlers()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        connected = await _connect_with_retry(client, config, stop_event)
        if not connected:
            return

        me = await client.get_me()
        logger.info(
            "Bot 已上线：@%s (id=%s)，下载目录：%s，全局限速：%s",
            me.username,
            me.id,
            config.download_dir,
            format_speed_limit(rate_limiter.limit_bps),
        )
        await service.register_bot_commands()
        await _init_user_client(user_client)
        await service.recover_pending_tasks()

        service.start_workers()
        disconnect_task = asyncio.create_task(client.run_until_disconnected())
        stop_task = asyncio.create_task(stop_event.wait())
        await asyncio.wait(
            {disconnect_task, stop_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
    finally:
        logger.info("正在优雅关闭 Bot 与下载队列...")
        await service.stop_workers()
        for cli in (client, user_client):
            if cli.is_connected():
                await cli.disconnect()
        await db.close()


def main() -> None:
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        logger.error("启动失败: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
