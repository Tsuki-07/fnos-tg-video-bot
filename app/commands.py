"""Telegram Bot slash-command menu registration, command handlers, and /ping diagnostics."""

from __future__ import annotations

import asyncio
import logging
import random
import shutil
import time
from pathlib import Path
from typing import TYPE_CHECKING

from telethon import Button, TelegramClient, events
from telethon.tl.functions import PingRequest
from telethon.tl.functions.bots import SetBotCommandsRequest
from telethon.tl.types import BotCommand, BotCommandScopeDefault

from app.filename import format_bytes, sanitize_subdir_name
from app.ratelimit import format_speed_limit, parse_speed_limit
from app.resume import cleanup_orphan_parts
from app.scheduler import parse_schedule_args

if TYPE_CHECKING:
    from app.bot import VideoBotService

logger = logging.getLogger(__name__)

BOT_COMMANDS: tuple[tuple[str, str], ...] = (
    ("status", "查看运行状态、活跃下载与磁盘剩余空间"),
    ("queue", "查看当前下载中与排队中的任务列表"),
    ("ping", "测试代理端口连通性与 Telegram MTProto 延迟"),
    ("limit", "查看或实时调整全局下载限速（如 /limit 5M）"),
    ("schedule", "设置分时段自动切速（如 /schedule 20:00-01:00 2M）"),
    ("pause", "暂停所有下载任务（保留已下分片）"),
    ("resume", "恢复暂停的下载任务"),
    ("cancel_all", "取消全部正在下载和排队的任务"),
    ("dir", "切换保存目录模式（flat / channel / 子目录名）"),
    ("filter", "过滤小体积或短时长广告视频"),
    ("recent", "查看最近下载的 10 个视频"),
    ("clean", "清理孤儿 .part 残留临时文件"),
    ("login", "绑定个人账号会话（支持禁止转发链接）"),
    ("logout", "解绑个人账号会话"),
    ("help", "查看完整使用帮助"),
)


def parse_size_threshold(raw: str) -> int:
    """Parse a human-readable size threshold (e.g. '5M', '500K', '0')."""
    text = raw.strip().lower()
    if text in {"0", "off", "none", "关闭", "无"}:
        return 0
    return parse_speed_limit(raw)


async def register_bot_commands(client: TelegramClient) -> None:
    """Register slash commands in Telegram's native command menu."""
    try:
        commands = [BotCommand(command=cmd, description=desc) for cmd, desc in BOT_COMMANDS]
        await client(
            SetBotCommandsRequest(
                scope=BotCommandScopeDefault(),
                lang_code="",
                commands=commands,
            )
        )
        logger.info("已自动注册 %d 条 Telegram 斜杠菜单命令", len(commands))
    except Exception as exc:
        logger.warning("注册 Telegram 斜杠菜单命令失败（不影响命令使用）：%s", exc)


async def _measure_tcp_latency(host: str, port: int, timeout: float = 5.0) -> tuple[bool, float, str]:
    """Measure TCP handshake RTT to a host:port endpoint."""
    started = time.perf_counter()
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=timeout)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        return True, elapsed_ms, "正常"
    except asyncio.TimeoutError:
        return False, timeout * 1000.0, f"连接超时（>{timeout:.0f}s）"
    except Exception as exc:
        return False, (time.perf_counter() - started) * 1000.0, str(exc)


async def _measure_mtproto_rtt(
    client: TelegramClient, samples: int = 3, timeout: float = 10.0
) -> list[float]:
    """Send Telegram MTProto PingRequest probes and return RTTs in milliseconds."""
    rtts: list[float] = []
    for _ in range(samples):
        ping_id = random.getrandbits(63)
        started = time.perf_counter()
        await asyncio.wait_for(client(PingRequest(ping_id=ping_id)), timeout=timeout)
        rtts.append((time.perf_counter() - started) * 1000.0)
    return rtts


def _format_rtt_stats(rtts: list[float]) -> str:
    avg_ms = sum(rtts) / len(rtts)
    min_ms = min(rtts)
    max_ms = max(rtts)
    if len(rtts) == 1:
        return f"`{avg_ms:.0f} ms`"
    return f"均 `{avg_ms:.0f} ms`（最小 `{min_ms:.0f}` / 最大 `{max_ms:.0f} ms`）"


def _latency_grade(avg_ms: float) -> str:
    if avg_ms < 120:
        return "🟢 极佳"
    if avg_ms < 280:
        return "🟡 良好"
    if avg_ms < 600:
        return "🟠 偏高"
    return "🔴 较慢"


async def build_ping_report(service: VideoBotService) -> str:
    """Run proxy TCP check and Telegram MTProto RTT probes, returning a Markdown report."""
    lines = ["📡 **网络与代理连通性测试**"]

    proxy_host = service.config.proxy_host
    proxy_port = service.config.proxy_port
    if proxy_host and proxy_port:
        ok, tcp_ms, detail = await _measure_tcp_latency(proxy_host, proxy_port)
        if ok:
            lines.append(
                f"• 代理端口 (`{service.config.proxy_summary}`)：🟢 可达（TCP `{tcp_ms:.1f} ms`）"
            )
        else:
            lines.append(
                f"• 代理端口 (`{service.config.proxy_summary}`)：🔴 不可达（{detail}）"
            )
    else:
        lines.append("• 代理通道：直连模式（未配置代理）")

    bot_dc = getattr(getattr(service.client, "session", None), "dc_id", "?")
    try:
        bot_rtts = await _measure_mtproto_rtt(service.client, samples=3)
        avg_ms = sum(bot_rtts) / len(bot_rtts)
        lines.append(
            f"• Bot 会话 (DC{bot_dc})：{_latency_grade(avg_ms)} · {_format_rtt_stats(bot_rtts)}"
        )
    except Exception as exc:
        lines.append(f"• Bot 会话 (DC{bot_dc})：🔴 探测失败（`{exc}`）")

    if service.user_client is not None:
        try:
            user_client = await service.ensure_user_connected()
            if await user_client.is_user_authorized():
                user_dc = getattr(getattr(user_client, "session", None), "dc_id", "?")
                user_rtts = await _measure_mtproto_rtt(user_client, samples=2)
                avg_ms = sum(user_rtts) / len(user_rtts)
                lines.append(
                    f"• 个人会话 (DC{user_dc})：{_latency_grade(avg_ms)} · {_format_rtt_stats(user_rtts)}"
                )
            else:
                lines.append("• 个人会话：未登录")
        except Exception as exc:
            lines.append(f"• 个人会话：🔴 探测失败（`{exc}`）")

    live_speed = service.current_total_speed_bps()
    limit_text = format_speed_limit(service.rate_limiter.limit_bps)
    if live_speed > 0:
        lines.append(f"• 当前实测总下载速度：`{format_bytes(live_speed)}/s`（限速：{limit_text}）")
    else:
        lines.append(f"• 当前全局限速：{limit_text}（暂无活跃下载）")

    return "\n".join(lines)


async def handle_command(
    service: VideoBotService, event: events.NewMessage.Event, text: str
) -> None:
    """Dispatch all Bot slash commands."""
    parts = text.split(maxsplit=1)
    cmd = parts[0].split("@")[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""
    sender_id = event.sender_id

    if cmd == "/cancel":
        cancelled_login = service.login_manager.cancel(sender_id)
        cancelled_rename = service.cancel_rename(sender_id)
        if cancelled_login:
            await event.reply("❎ 已取消当前个人账号登录流程。")
        elif cancelled_rename:
            await event.reply("❎ 已取消修改文件名。")
        else:
            await event.reply(
                "当前没有进行中的登录或改名流程。如需取消下载，请点击进度消息下的 `❌ 取消下载` 按钮或发 `/cancel_all`。"
            )
        return

    if cmd == "/cancel_all":
        count = await service.cancel_all_tasks()
        await event.reply(f"🛑 已取消全部下载与排队任务（共 {count} 个），临时文件已清理。")
        return

    if cmd == "/pause":
        if service.rate_limiter.is_paused:
            await event.reply("⏸️ 当前已经处于暂停状态，发送 `/resume` 恢复下载。")
        else:
            service.rate_limiter.pause()
            await service.refresh_active_cards()
            await event.reply("⏸️ **已暂停所有下载任务**（已下分片全部保留，发送 `/resume` 随时继续）。")
        return

    if cmd == "/resume":
        if not service.rate_limiter.is_paused:
            await event.reply("▶️ 当前没有处于暂停状态。")
        else:
            service.rate_limiter.resume()
            await service.refresh_active_cards()
            await event.reply("▶️ **已恢复下载任务！**")
        return

    if cmd == "/clean":
        pending_records = await service.db.list_pending_tasks()
        keep_parts = {Path(r.part_path) for r in pending_records}
        keep_parts.update(service.protected_part_paths())
        deleted_cnt, freed = cleanup_orphan_parts(service.config.download_dir, keep_parts)
        if deleted_cnt == 0:
            await event.reply("✨ 没有发现孤儿 `.part` 残留文件（正在下载或待续传的任务文件已受保护）。")
        else:
            await event.reply(
                f"🧹 **残留清理完成**：共删除 `{deleted_cnt}` 个孤儿临时文件，释放 `{format_bytes(freed)}` 空间。"
            )
        return

    if cmd == "/login":
        await service.login_manager.start_login(event, sender_id)
        return

    if cmd == "/logout":
        await service.login_manager.logout(event, sender_id)
        return

    if cmd == "/ping":
        probing = await event.reply("📡 正在测试代理连通性与 Telegram DC 延迟，请稍候...")
        report = await build_ping_report(service)
        await service.safe_edit(probing, report)
        return

    if cmd == "/queue":
        active_lines = service.format_active_lines()
        queued_tasks = service.list_queued_tasks()
        failed_tasks = await service.db.list_failed_tasks()
        lines = [
            f"📋 **任务队列总览**（{'⏸️ 已暂停' if service.rate_limiter.is_paused else '▶️ 运行中'}）",
            f"\n⏬ **正在下载（{len(active_lines)}）**：",
        ]
        if active_lines:
            lines.extend(active_lines)
        else:
            lines.append("  （暂无）")

        lines.append(f"\n⏳ **排队等待（{len(queued_tasks)}）**：")
        buttons: list[list[Button]] = []
        if queued_tasks:
            max_show = 15
            for idx, task in enumerate(queued_tasks[:max_show], start=1):
                subdir_tag = f" [{task.subdir}]" if task.subdir else ""
                lines.append(
                    f"  {idx}. `{task.final_path.name}` ({format_bytes(task.doc.size)}){subdir_tag}"
                )
            if len(queued_tasks) > max_show:
                lines.append(f"  … 还有 {len(queued_tasks) - max_show} 个任务在排队")
            # Provide quick rename & cancel buttons for the first few queued items
            for idx, task in enumerate(queued_tasks[:5], start=1):
                short_name = task.final_path.name
                if len(short_name) > 16:
                    short_name = short_name[:14] + "…"
                buttons.append(
                    [
                        Button.inline(
                            f"✏️ 改名 #{idx}",
                            data=f"rename:{task.file_unique_id}".encode("utf-8"),
                        ),
                        Button.inline(
                            f"❌ 取消 #{idx} {short_name}",
                            data=f"cancel:{task.file_unique_id}".encode("utf-8"),
                        ),
                    ]
                )
        else:
            lines.append("  （暂无）")

        if failed_tasks:
            lines.append(f"\n⚠️ **最近失败可重试（{len(failed_tasks)}）**：")
            for rec in failed_tasks[:3]:
                short_name = rec.target_filename
                if len(short_name) > 22:
                    short_name = short_name[:20] + "…"
                lines.append(f"  • `{rec.target_filename}`（{rec.failed_at}）")
                buttons.append(
                    [
                        Button.inline(
                            f"🔄 重试 {short_name}",
                            data=f"retry:{rec.file_unique_id}".encode("utf-8"),
                        )
                    ]
                )

        await event.reply("\n".join(lines), buttons=buttons or None)
        return

    if cmd == "/limit":
        if not arg:
            current_text = format_speed_limit(service.rate_limiter.limit_bps)
            sched_text = service.speed_schedule.format_summary() if service.speed_schedule else "未启用"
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

        service.rate_limiter.set_limit(new_limit_bps)
        await service.db.set_setting(service.SPEED_LIMIT_SETTING_KEY, str(new_limit_bps))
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
            sched_text = service.speed_schedule.format_summary() if service.speed_schedule else "未启用"
            await event.reply(
                f"⏰ **当前分时段自动限速**：{sched_text}\n\n"
                "设置方式（支持跨午夜，如晚上限速、半夜自动全速）：\n"
                "• `/schedule 20:00-01:00 2M` - 20:00~01:00 限速 2M，其余时段不限速\n"
                "• `/schedule 19:00-23:30 2M 10M` - 高峰 2M，其余时段 10M\n"
                "• `/schedule off` - 关闭定时限速"
            )
            return

        if arg.lower() in {"off", "none", "disable", "关闭", "取消"}:
            service.speed_schedule = None
            service.reset_schedule_window()
            await service.db.delete_setting(service.SPEED_SCHEDULE_SETTING_KEY)
            await event.reply("✅ 已关闭分时段自动限速（当前手动 `/limit` 设置保持不变）。")
            return

        try:
            new_schedule = parse_schedule_args(arg)
        except ValueError as exc:
            await event.reply(f"⚠️ {exc}")
            return

        service.speed_schedule = new_schedule
        await service.db.set_setting(service.SPEED_SCHEDULE_SETTING_KEY, new_schedule.to_json())
        await service.apply_schedule_if_needed(force=True)
        await event.reply(
            f"✅ **分时段自动限速已启用**：\n{new_schedule.format_summary()}\n"
            f"当前已立即应用：`{format_speed_limit(service.rate_limiter.limit_bps)}`"
        )
        return

    if cmd == "/filter":
        if not arg:
            await event.reply(
                f"🧹 **当前小视频/广告过滤规则**：{service.filter_summary()}\n\n"
                "调整方式（重启后保持）：\n"
                "• `/filter size 5M` - 跳过小于 5 MB 的视频（设为 `0` 关闭）\n"
                "• `/filter duration 15` - 跳过短于 15 秒的视频（设为 `0` 关闭）\n"
                "• `/filter off` - 关闭全部过滤规则"
            )
            return

        if arg.lower() in {"off", "none", "关闭", "取消"}:
            service.min_video_size_bytes = 0
            service.min_video_duration_sec = 0
            await service.db.set_setting(service.MIN_SIZE_SETTING_KEY, "0")
            await service.db.set_setting(service.MIN_DURATION_SETTING_KEY, "0")
            await event.reply("✅ 已关闭全部视频过滤规则，将下载所有转发/链接视频。")
            return

        sub_parts = arg.split(maxsplit=1)
        if len(sub_parts) != 2:
            await event.reply("⚠️ 用法：`/filter size 5M`、`/filter duration 15` 或 `/filter off`")
            return
        field, val = sub_parts[0].lower(), sub_parts[1].strip()
        if field in {"size", "体积", "大小"}:
            try:
                size_bytes = parse_size_threshold(val)
            except ValueError as exc:
                await event.reply(f"⚠️ {exc}")
                return
            service.min_video_size_bytes = size_bytes
            await service.db.set_setting(service.MIN_SIZE_SETTING_KEY, str(size_bytes))
            await event.reply(f"✅ 已更新过滤规则：{service.filter_summary()}")
            return
        if field in {"duration", "dur", "time", "时长"}:
            try:
                sec = int(val)
                if sec < 0:
                    raise ValueError
            except ValueError:
                await event.reply("⚠️ 时长请输入非负整数（单位：秒），例如 `/filter duration 15` 或 `/filter duration 0`。")
                return
            service.min_video_duration_sec = sec
            await service.db.set_setting(service.MIN_DURATION_SETTING_KEY, str(sec))
            await event.reply(f"✅ 已更新过滤规则：{service.filter_summary()}")
            return

        await event.reply("⚠️ 仅支持 `size`（体积）或 `duration`（时长），例如 `/filter size 5M`。")
        return

    if cmd == "/dir":
        if not arg:
            await event.reply(
                f"📂 **当前保存目录模式**：{service.dir_mode_summary()}\n"
                f"📁 根目录：`{service.display_dir}`\n\n"
                "切换方式（对后续新任务生效，重启后保持）：\n"
                "• `/dir flat` - 平铺保存在根目录\n"
                "• `/dir channel` - 按来源频道/群组名自动建子文件夹\n"
                "• `/dir 动漫` - 保存到指定子目录（例如 `动漫`）"
            )
            return

        low = arg.lower()
        if low in {"flat", "root", "off", "平铺", "根目录"}:
            service.dir_mode = "flat"
        elif low in {"channel", "auto", "频道", "自动"}:
            service.dir_mode = "channel"
        else:
            safe_sub = sanitize_subdir_name(arg)
            service.dir_mode = f"custom:{safe_sub}"

        await service.db.set_setting(service.DIR_MODE_SETTING_KEY, service.dir_mode)
        await event.reply(f"✅ 保存目录模式已切换为：**{service.dir_mode_summary()}**")
        return

    if cmd in {"/start", "/help"}:
        user_status = await service.login_manager.get_status_text()
        limit_text = format_speed_limit(service.rate_limiter.limit_bps)
        sched_text = service.speed_schedule.format_summary() if service.speed_schedule else "未启用"
        await event.reply(
            "🎬 **飞牛 NAS 视频自动下载 Bot 已就绪**\n\n"
            "• **普通视频**：直接转发给我（支持 2GB~4GB、断点续传、配文自动命名）\n"
            "• **禁止转发的视频**：发单条链接或区间链接（如 `https://t.me/c/.../100-115`）\n\n"
            f"📁 保存模式：{service.dir_mode_summary()}（`{service.display_dir}`）\n"
            f"🌐 代理通道：`{service.config.proxy_summary}`\n"
            f"⚙️ 并发任务：{service.config.max_concurrent_downloads} · 单片连接：{service.config.download_workers}\n"
            f"🚦 全局限速：{limit_text}\n"
            f"⏰ 定时限速：{sched_text}\n"
            f"🧹 视频过滤：{service.filter_summary()}\n"
            f"👤 个人会话：{user_status}\n\n"
            "常用命令：\n"
            "• `/status` / `/queue` / `/recent` - 运行状态、排队列表与下载记录\n"
            "• `/ping` - 测试代理端口与 Telegram DC 延迟\n"
            "• `/limit [速度]` - 实时限速（如 `/limit 5M`、`/limit 0`）\n"
            "• `/schedule [时段 速度]` - 分时段自动切速（如 `/schedule 20:00-01:00 2M`）\n"
            "• `/pause` / `/resume` / `/cancel_all` - 暂停、恢复或清空全部任务\n"
            "• `/dir [flat|channel|名称]` - 切换平铺或子目录归类\n"
            "• `/filter [size|duration|off]` - 过滤小体积/短时长广告视频\n"
            "• `/clean` - 清理孤儿 `.part` 残留文件\n"
            "• `/login` / `/logout` - 个人账号会话管理"
        )
        return

    if cmd == "/status":
        total_count, total_bytes = await service.db.get_summary()
        usage = shutil.disk_usage(service.config.download_dir)
        user_status = await service.login_manager.get_status_text()
        limit_text = format_speed_limit(service.rate_limiter.limit_bps)
        sched_text = service.speed_schedule.format_summary() if service.speed_schedule else "未启用"
        run_state = "⏸️ 已暂停" if service.rate_limiter.is_paused else "▶️ 运行中"
        min_free_text = (
            format_bytes(service.config.min_free_space_bytes)
            if service.config.min_free_space_bytes > 0
            else "未开启"
        )
        active_lines = "\n".join(service.format_active_lines()) or "  （暂无）"
        await event.reply(
            "📊 **运行状态**\n"
            f"• 队列状态：{run_state}\n"
            f"• 个人会话：{user_status}\n"
            f"• 全局限速：{limit_text}\n"
            f"• 定时限速：{sched_text}\n"
            f"• 保存模式：{service.dir_mode_summary()}\n"
            f"• 过滤规则：{service.filter_summary()}\n"
            f"• 正在下载（{len(service.active_files)}）：\n{active_lines}\n"
            f"• 排队等待：{service.queued_count} 个（发 `/queue` 查看详情）\n"
            f"• 累计已下载：{total_count} 个（{format_bytes(total_bytes)}）\n"
            f"• 存储空间剩余：{format_bytes(usage.free)} / {format_bytes(usage.total)}（保护阈值 {min_free_text}）"
        )
        return

    if cmd == "/recent":
        records = await service.db.list_recent(10)
        if not records:
            await event.reply("📭 还没有下载记录，转发一个视频或发个消息链接试试吧。")
            return
        lines = [
            f"{idx}. `{rec.file_name}` ({format_bytes(rec.file_size)}) · {rec.downloaded_at}"
            for idx, rec in enumerate(records, start=1)
        ]
        await event.reply("🕘 **最近下载记录**\n" + "\n".join(lines))
