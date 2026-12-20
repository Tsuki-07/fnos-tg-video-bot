"""Global async token-bucket rate limiter and speed-limit parsing helpers."""

from __future__ import annotations

import asyncio
import re
import time

from app.filename import format_bytes

MIN_SPEED_LIMIT_BPS = 1024  # 1 KB/s minimum when throttling is enabled

_UNLIMITED_TOKENS = frozenset({"0", "off", "none", "unlimited", "disable", "disabled", "不限速", "关闭", "取消"})
_SPEED_RE = re.compile(
    r"^\s*(?P<num>\d+(?:\.\d+)?)\s*(?P<unit>[a-zA-Z/]*)\s*$"
)

# Byte-based units (case-insensitive, convenient for mobile typing like "5m", "800k", "5mb/s")
_BYTE_UNIT_MULTIPLIERS: dict[str, float] = {
    "": 1024.0 * 1024.0,  # Bare positive number defaults to MB/s (e.g. "/limit 5" -> 5 MB/s)
    "b": 1.0,
    "b/s": 1.0,
    "k": 1024.0,
    "kb": 1024.0,
    "k/s": 1024.0,
    "kb/s": 1024.0,
    "m": 1024.0 * 1024.0,
    "mb": 1024.0 * 1024.0,
    "m/s": 1024.0 * 1024.0,
    "mb/s": 1024.0 * 1024.0,
    "g": 1024.0 * 1024.0 * 1024.0,
    "gb": 1024.0 * 1024.0 * 1024.0,
    "g/s": 1024.0 * 1024.0 * 1024.0,
    "gb/s": 1024.0 * 1024.0 * 1024.0,
}

# Bit-based networking units (e.g. "40Mbps" -> 5,000,000 B/s)
_BIT_UNIT_MULTIPLIERS: dict[str, float] = {
    "bps": 1.0 / 8.0,
    "kbps": 1_000.0 / 8.0,
    "mbps": 1_000_000.0 / 8.0,
    "gbps": 1_000_000_000.0 / 8.0,
}


def parse_speed_limit(raw: str) -> int:
    """Parse a human-friendly speed limit into bytes/sec (0 means unlimited).

    Examples:
        "0" / "off" / "不限速" -> 0
        "5" / "5M" / "5MB" / "5MB/s" -> 5 * 1024 * 1024
        "800K" / "800KB/s" -> 800 * 1024
        "40Mbps" -> 5_000_000
    """
    text = raw.strip()
    if not text:
        raise ValueError("限速值不能为空")

    lowered = text.lower()
    if lowered in _UNLIMITED_TOKENS:
        return 0

    match = _SPEED_RE.match(text)
    if not match:
        raise ValueError(
            f"无法识别限速格式: {raw!r}（示例：5M、800K、2.5MB、40Mbps 或 0 表示不限速）"
        )

    value = float(match.group("num"))
    unit = match.group("unit").lower()

    if unit in _BYTE_UNIT_MULTIPLIERS:
        bps = int(round(value * _BYTE_UNIT_MULTIPLIERS[unit]))
    elif unit in _BIT_UNIT_MULTIPLIERS:
        bps = int(round(value * _BIT_UNIT_MULTIPLIERS[unit]))
    else:
        raise ValueError(
            f"不支持的限速单位: {match.group('unit')!r}（支持 B、K/KB、M/MB、G/GB、Kbps/Mbps 或 0）"
        )

    if bps == 0:
        return 0
    if bps < MIN_SPEED_LIMIT_BPS:
        raise ValueError("限速值不能小于 1 KB/s（如需取消限速请设为 0）")
    return bps


def format_speed_limit(limit_bps: int, *, include_mbps: bool = True) -> str:
    """Format bytes/sec limit for Telegram status and command messages."""
    if limit_bps <= 0:
        return "不限速"
    base = f"{format_bytes(limit_bps)}/s"
    if not include_mbps:
        return base
    mbps = (limit_bps * 8.0) / 1_000_000.0
    if mbps >= 0.1:
        return f"{base}（约 {mbps:.1f} Mbps）"
    kbps = (limit_bps * 8.0) / 1_000.0
    return f"{base}（约 {kbps:.0f} Kbps）"


class AsyncRateLimiter:
    """Global async token-bucket rate limiter shared across all download tasks and workers.

    Supports live hot-updating via `set_limit()` without restarting active downloads.
    """

    def __init__(self, limit_bps: int = 0, *, max_burst_bytes: int = 512 * 1024) -> None:
        if limit_bps < 0:
            raise ValueError(f"限速值不能为负数: {limit_bps}")
        if max_burst_bytes <= 0:
            raise ValueError(f"max_burst_bytes 必须大于 0: {max_burst_bytes}")
        self._limit_bps: int = int(limit_bps)
        self._max_burst_bytes: int = int(max_burst_bytes)
        self._tokens: float = 0.0
        self._last_refill: float = time.monotonic()
        self._waiting: bool = False
        self._queue_lock = asyncio.Lock()
        self._changed = asyncio.Event()
        self._unpaused = asyncio.Event()
        self._unpaused.set()

    @property
    def limit_bps(self) -> int:
        return self._limit_bps

    @property
    def is_limited(self) -> bool:
        return self._limit_bps > 0

    @property
    def is_paused(self) -> bool:
        return not self._unpaused.is_set()

    def pause(self) -> None:
        """Pause all active and upcoming bandwidth acquisitions."""
        self._unpaused.clear()
        prev_event = self._changed
        self._changed = asyncio.Event()
        prev_event.set()

    def resume(self) -> None:
        """Resume bandwidth acquisitions immediately."""
        self._last_refill = time.monotonic()
        self._tokens = 0.0
        self._unpaused.set()
        prev_event = self._changed
        self._changed = asyncio.Event()
        prev_event.set()

    def _burst_capacity(self, rate: int) -> float:
        # Cap idle burst at 0.5s of bandwidth and at most max_burst_bytes (default 512 KB).
        return min(float(rate) * 0.5, float(self._max_burst_bytes))

    def set_limit(self, limit_bps: int) -> None:
        """Update global speed limit in bytes/sec (0 disables throttling) immediately."""
        if limit_bps < 0:
            raise ValueError(f"限速值不能为负数: {limit_bps}")
        new_limit = int(limit_bps)
        if new_limit == self._limit_bps:
            return

        if not self._waiting:
            now = time.monotonic()
            if self._limit_bps > 0:
                elapsed = max(0.0, now - self._last_refill)
                prev_cap = self._burst_capacity(self._limit_bps)
                self._tokens = min(prev_cap, self._tokens + elapsed * self._limit_bps)
            else:
                self._tokens = 0.0
            self._last_refill = now
            if new_limit > 0:
                self._tokens = min(self._tokens, self._burst_capacity(new_limit))
            else:
                self._tokens = 0.0

        self._limit_bps = new_limit
        prev_event = self._changed
        self._changed = asyncio.Event()
        prev_event.set()

    async def acquire(self, nbytes: int) -> None:
        """Wait until unpaused and `nbytes` of bandwidth budget is available under the global limit."""
        if not self._unpaused.is_set():
            await self._unpaused.wait()

        if nbytes <= 0 or self._limit_bps <= 0:
            return

        async with self._queue_lock:
            if not self._unpaused.is_set():
                await self._unpaused.wait()

            rate = self._limit_bps
            if rate <= 0:
                return

            now = time.monotonic()
            elapsed = max(0.0, now - self._last_refill)
            self._last_refill = now
            self._tokens = min(self._burst_capacity(rate), self._tokens + elapsed * rate)

            remaining = float(nbytes)
            if self._tokens >= remaining:
                self._tokens -= remaining
                return

            if self._tokens > 0:
                remaining -= self._tokens
                self._tokens = 0.0

            while remaining > 0:
                if not self._unpaused.is_set():
                    await self._unpaused.wait()
                    self._last_refill = time.monotonic()

                rate = self._limit_bps
                if rate <= 0:
                    self._last_refill = time.monotonic()
                    self._tokens = 0.0
                    return

                wait_sec = remaining / rate
                changed_event = self._changed
                self._waiting = True
                try:
                    await asyncio.wait_for(changed_event.wait(), timeout=wait_sec)
                except asyncio.TimeoutError:
                    pass
                finally:
                    self._waiting = False

                if not self._unpaused.is_set():
                    await self._unpaused.wait()
                    self._last_refill = time.monotonic()
                    continue

                now = time.monotonic()
                elapsed = max(0.0, now - self._last_refill)
                self._last_refill = now
                earned = elapsed * rate
                if earned >= remaining:
                    cur_rate = self._limit_bps
                    if cur_rate > 0:
                        self._tokens = min(self._burst_capacity(cur_rate), earned - remaining)
                    else:
                        self._tokens = 0.0
                    return
                remaining -= earned
