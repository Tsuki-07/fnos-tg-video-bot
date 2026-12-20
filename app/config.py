"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from app.ratelimit import parse_speed_limit


def _require_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"缺少必填环境变量: {name}")
    return value


def _parse_int_env(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是整数，当前值: {raw!r}") from exc
    if parsed < minimum:
        raise ValueError(f"环境变量 {name} 不能小于 {minimum}，当前值: {parsed}")
    return parsed


def _parse_allowed_users(raw: str) -> frozenset[int]:
    user_ids: set[int] = set()
    for part in raw.split(","):
        item = part.strip()
        if not item:
            continue
        try:
            user_ids.add(int(item))
        except ValueError as exc:
            raise ValueError(f"ALLOWED_USER_IDS 包含无效的数字 ID: {item!r}") from exc
    if not user_ids:
        raise ValueError("ALLOWED_USER_IDS 不能为空，请至少填写你自己的 Telegram 数字 ID")
    return frozenset(user_ids)


@dataclass(frozen=True)
class Config:
    bot_token: str
    api_id: int
    api_hash: str
    allowed_user_ids: frozenset[int]
    download_dir: Path
    data_dir: Path
    proxy_type: str | None
    proxy_host: str | None
    proxy_port: int | None
    proxy_username: str | None
    proxy_password: str | None
    max_concurrent_downloads: int
    download_workers: int
    parallel_threshold_bytes: int
    progress_interval_sec: float
    download_speed_limit_bps: int = 0
    min_free_space_bytes: int = 20 * 1024 * 1024 * 1024
    min_video_size_bytes: int = 0
    min_video_duration_sec: int = 0
    telethon_log_level: str = "ERROR"

    @property
    def telethon_proxy(self) -> dict[str, Any] | None:
        """Build a proxy dictionary compatible with Telethon + python-socks."""
        if not self.proxy_host or not self.proxy_port:
            return None
        proxy: dict[str, Any] = {
            "proxy_type": self.proxy_type or "socks5",
            "addr": self.proxy_host,
            "port": self.proxy_port,
            "rdns": True,
        }
        if self.proxy_username:
            proxy["username"] = self.proxy_username
        if self.proxy_password:
            proxy["password"] = self.proxy_password
        return proxy

    @property
    def proxy_summary(self) -> str:
        if not self.proxy_host or not self.proxy_port:
            return "未启用（直连）"
        return f"{self.proxy_type or 'socks5'}://{self.proxy_host}:{self.proxy_port}"


def load_config() -> Config:
    """Load and validate configuration from environment / .env file."""
    load_dotenv(override=False)

    bot_token = _require_env("BOT_TOKEN")
    api_id_raw = _require_env("API_ID")
    try:
        api_id = int(api_id_raw)
    except ValueError as exc:
        raise ValueError(f"API_ID 必须是整数，当前值: {api_id_raw!r}") from exc

    api_hash = _require_env("API_HASH")
    allowed_user_ids = _parse_allowed_users(_require_env("ALLOWED_USER_IDS"))

    download_dir = Path(os.getenv("DOWNLOAD_DIR", "/downloads").strip() or "/downloads")
    data_dir = Path(os.getenv("DATA_DIR", "/app/data").strip() or "/app/data")

    proxy_host = os.getenv("PROXY_HOST", "").strip() or None
    proxy_type = (os.getenv("PROXY_TYPE", "socks5").strip().lower() or "socks5") if proxy_host else None
    if proxy_type and proxy_type not in {"socks5", "socks4", "http"}:
        raise ValueError(f"PROXY_TYPE 仅支持 socks5 / socks4 / http，当前值: {proxy_type!r}")
    proxy_port = _parse_int_env("PROXY_PORT", 20170, minimum=1) if proxy_host else None
    proxy_username = os.getenv("PROXY_USERNAME", "").strip() or None
    proxy_password = os.getenv("PROXY_PASSWORD", "").strip() or None

    max_concurrent = _parse_int_env("MAX_CONCURRENT_DOWNLOADS", 2, minimum=1)
    download_workers = _parse_int_env("DOWNLOAD_WORKERS", 4, minimum=1)
    threshold_mb = _parse_int_env("PARALLEL_THRESHOLD_MB", 10, minimum=1)
    progress_sec = float(_parse_int_env("PROGRESS_INTERVAL_SEC", 5, minimum=2))
    speed_limit_raw = os.getenv("DOWNLOAD_SPEED_LIMIT", "").strip()
    speed_limit_bps = parse_speed_limit(speed_limit_raw) if speed_limit_raw else 0
    min_free_gb = _parse_int_env("MIN_FREE_SPACE_GB", 20, minimum=0)
    min_video_mb = _parse_int_env("MIN_VIDEO_SIZE_MB", 0, minimum=0)
    min_video_dur = _parse_int_env("MIN_VIDEO_DURATION_SEC", 0, minimum=0)
    telethon_log_level = (os.getenv("TELETHON_LOG_LEVEL", "ERROR").strip().upper() or "ERROR")
    if telethon_log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        telethon_log_level = "ERROR"

    return Config(
        bot_token=bot_token,
        api_id=api_id,
        api_hash=api_hash,
        allowed_user_ids=allowed_user_ids,
        download_dir=download_dir,
        data_dir=data_dir,
        proxy_type=proxy_type,
        proxy_host=proxy_host,
        proxy_port=proxy_port,
        proxy_username=proxy_username,
        proxy_password=proxy_password,
        max_concurrent_downloads=max_concurrent,
        download_workers=download_workers,
        parallel_threshold_bytes=threshold_mb * 1024 * 1024,
        progress_interval_sec=progress_sec,
        download_speed_limit_bps=speed_limit_bps,
        min_free_space_bytes=min_free_gb * 1024 * 1024 * 1024,
        min_video_size_bytes=min_video_mb * 1024 * 1024,
        min_video_duration_sec=min_video_dur,
        telethon_log_level=telethon_log_level,
    )
