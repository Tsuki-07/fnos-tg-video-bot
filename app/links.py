"""Parse Telegram message links (public, private /c/, topic, and message ID ranges)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import parse_qs, urlparse

MAX_LINK_RANGE = 100  # Maximum number of messages expanded per range link

_NON_MESSAGE_SLUGS = frozenset(
    {
        "joinchat",
        "addstickers",
        "addemoji",
        "addtheme",
        "addlist",
        "boost",
        "giftcode",
        "proxy",
        "socks",
        "share",
        "iv",
        "s",
        "login",
    }
)

_TRAILING_PUNCT = ".,);!?'\"。，、；：！？）】》」』”’"

_URL_RE = re.compile(r"(?:https?://)?(?:t\.me|telegram\.me)/[^\s<>\"'。，、；：！？）】》」』”’]+", re.IGNORECASE)
_MSG_ID_OR_RANGE_RE = re.compile(r"^(?P<start>\d+)(?:-(?P<end>\d+))?$")


@dataclass(frozen=True)
class ParsedMessageLink:
    raw_url: str
    peer: int | str
    msg_id: int
    single: bool = False
    end_msg_id: int | None = None

    @property
    def is_range(self) -> bool:
        return self.end_msg_id is not None and self.end_msg_id > self.msg_id

    @property
    def range_count(self) -> int:
        if self.end_msg_id is None:
            return 1
        return max(1, self.end_msg_id - self.msg_id + 1)

    def iter_message_ids(self) -> list[int]:
        if self.end_msg_id is None:
            return [self.msg_id]
        return list(range(self.msg_id, self.end_msg_id + 1))


def _parse_msg_segment(segment: str) -> tuple[int, int | None] | None:
    match = _MSG_ID_OR_RANGE_RE.match(segment)
    if not match:
        return None
    start = int(match.group("start"))
    end_raw = match.group("end")
    if start <= 0:
        return None
    if end_raw is None:
        return start, None
    end = int(end_raw)
    if end <= 0:
        return None
    if end < start:
        start, end = end, start
    if start == end:
        return start, None
    if end - start + 1 > MAX_LINK_RANGE:
        # Clamp or reject excessive ranges? Rejecting prevents accidental floods.
        return None
    return start, end


def parse_telegram_link(url: str) -> ParsedMessageLink | None:
    """Parse a Telegram message URL (single or range like .../100-115)."""
    raw = url.strip().rstrip(_TRAILING_PUNCT)
    if not raw:
        return None
    if not raw.lower().startswith(("http://", "https://")):
        raw = f"https://{raw}"

    parsed = urlparse(raw)
    host = parsed.netloc.lower()
    if host not in {"t.me", "www.t.me", "telegram.me", "www.telegram.me"}:
        return None

    parts = [part for part in parsed.path.split("/") if part]
    if len(parts) < 2:
        return None

    query = parse_qs(parsed.query)
    single = "single" in query or parsed.query.lower() == "single"

    # Private supergroup/channel link: t.me/c/<channel_id>[/<topic_id>]/<msg_id[-end_msg_id]>
    if parts[0].lower() == "c":
        if len(parts) not in {3, 4}:
            return None
        raw_channel_id = parts[1]
        if not raw_channel_id.isdigit():
            return None
        if len(parts) == 4 and not parts[2].isdigit():
            return None
        msg_bounds = _parse_msg_segment(parts[-1])
        if msg_bounds is None:
            return None
        start_id, end_id = msg_bounds
        return ParsedMessageLink(
            raw_url=raw,
            peer=int(f"-100{raw_channel_id}"),
            msg_id=start_id,
            single=single,
            end_msg_id=end_id,
        )

    # Public channel/group link: t.me/<username>[/<topic_id>]/<msg_id[-end_msg_id]>
    username = parts[0]
    if username.startswith("+") or username.lower() in _NON_MESSAGE_SLUGS:
        return None
    if len(parts) not in {2, 3}:
        return None
    if len(parts) == 3 and not parts[1].isdigit():
        return None
    msg_bounds = _parse_msg_segment(parts[-1])
    if msg_bounds is None:
        return None
    start_id, end_id = msg_bounds

    return ParsedMessageLink(
        raw_url=raw,
        peer=username,
        msg_id=start_id,
        single=single,
        end_msg_id=end_id,
    )


def extract_telegram_links(text: str) -> list[ParsedMessageLink]:
    """Extract deduplicated Telegram message links in appearance order."""
    results: list[ParsedMessageLink] = []
    seen: set[tuple[int | str, int, int | None]] = set()
    for match in _URL_RE.finditer(text):
        parsed = parse_telegram_link(match.group(0))
        if parsed is None:
            continue
        key = (parsed.peer, parsed.msg_id, parsed.end_msg_id)
        if key in seen:
            continue
        seen.add(key)
        results.append(parsed)
    return results
