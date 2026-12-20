"""Time-window automatic download speed scheduler."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime, time as dt_time

from app.ratelimit import format_speed_limit, parse_speed_limit

_WINDOW_RE = re.compile(
    r"^\s*(?P<sh>\d{1,2}):(?P<sm>\d{2})\s*[-~至到]\s*(?P<eh>\d{1,2}):(?P<em>\d{2})\s*$"
)


def _validate_hhmm(hour: int, minute: int) -> str:
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(f"时间超出有效范围: {hour:02d}:{minute:02d}（需为 00:00 ~ 23:59）")
    return f"{hour:02d}:{minute:02d}"


def _to_minutes(hhmm: str) -> int:
    h_str, m_str = hhmm.split(":", 1)
    return int(h_str) * 60 + int(m_str)


@dataclass(frozen=True)
class SpeedSchedule:
    """Automatic speed limit rule for a daily time window (supports overnight wrap-around)."""

    start_hhmm: str
    end_hhmm: str
    window_limit_bps: int
    other_limit_bps: int = 0
    enabled: bool = True

    def is_in_window(self, now: datetime | dt_time | None = None) -> bool:
        if now is None:
            current = datetime.now().time()
        elif isinstance(now, datetime):
            current = now.time()
        else:
            current = now

        cur_min = current.hour * 60 + current.minute
        start_min = _to_minutes(self.start_hhmm)
        end_min = _to_minutes(self.end_hhmm)

        if start_min == end_min:
            return True
        if start_min < end_min:
            return start_min <= cur_min < end_min
        # Overnight window, e.g. 20:00 - 01:00
        return cur_min >= start_min or cur_min < end_min

    def target_limit_bps(self, now: datetime | dt_time | None = None) -> int:
        return self.window_limit_bps if self.is_in_window(now) else self.other_limit_bps

    def format_summary(self, now: datetime | dt_time | None = None) -> str:
        if not self.enabled:
            return "未启用"
        in_win = self.is_in_window(now)
        state = "当前处于限速时段" if in_win else "当前处于非限速时段"
        return (
            f"{self.start_hhmm}-{self.end_hhmm} 限速 {format_speed_limit(self.window_limit_bps, include_mbps=False)}，"
            f"其余时段 {format_speed_limit(self.other_limit_bps, include_mbps=False)}（{state}）"
        )

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str) -> SpeedSchedule | None:
        try:
            data = json.loads(raw)
            if not isinstance(data, dict):
                return None
            start_hhmm = str(data["start_hhmm"])
            end_hhmm = str(data["end_hhmm"])
            # Validate times
            sh, sm = (int(x) for x in start_hhmm.split(":", 1))
            eh, em = (int(x) for x in end_hhmm.split(":", 1))
            start_hhmm = _validate_hhmm(sh, sm)
            end_hhmm = _validate_hhmm(eh, em)
            win_bps = int(data["window_limit_bps"])
            other_bps = int(data.get("other_limit_bps", 0))
            enabled = bool(data.get("enabled", True))
            if win_bps < 0 or other_bps < 0:
                return None
            return cls(
                start_hhmm=start_hhmm,
                end_hhmm=end_hhmm,
                window_limit_bps=win_bps,
                other_limit_bps=other_bps,
                enabled=enabled,
            )
        except Exception:
            return None


def parse_schedule_args(raw: str) -> SpeedSchedule:
    """Parse `/schedule 20:00-01:00 2M [10M]` arguments."""
    tokens = raw.strip().split()
    if len(tokens) not in {2, 3}:
        raise ValueError(
            "参数格式错误。示例：`/schedule 20:00-01:00 2M` 或 `/schedule 20:00-08:00 2M 10M`"
        )

    match = _WINDOW_RE.match(tokens[0])
    if not match:
        raise ValueError(
            f"时间段格式不对：{tokens[0]!r}（请使用 HH:MM-HH:MM，例如 `20:00-01:00`）"
        )

    start_hhmm = _validate_hhmm(int(match.group("sh")), int(match.group("sm")))
    end_hhmm = _validate_hhmm(int(match.group("eh")), int(match.group("em")))
    if start_hhmm == end_hhmm:
        raise ValueError("开始时间和结束时间不能相同")

    window_limit = parse_speed_limit(tokens[1])
    other_limit = parse_speed_limit(tokens[2]) if len(tokens) == 3 else 0
    return SpeedSchedule(
        start_hhmm=start_hhmm,
        end_hhmm=end_hhmm,
        window_limit_bps=window_limit,
        other_limit_bps=other_limit,
        enabled=True,
    )
