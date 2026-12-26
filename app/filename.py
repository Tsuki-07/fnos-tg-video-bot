"""Filename sanitization, extension inference, and collision-safe path allocation."""

from __future__ import annotations

import mimetypes
import os
import re
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path

_ILLEGAL_CHARS_RE = re.compile(r'[\\/:*?"<>|\x00-\x1f]')
_WHITESPACE_RE = re.compile(r"\s+")
_URL_STRIP_RE = re.compile(r"https?://\S+|t\.me/\S+", re.IGNORECASE)
_GENERIC_STEM_RE = re.compile(
    r"^(?:"
    r"(?:video|vid|img|mov|clip|file|doc|document|movie|media|tg|telegram|download|untitled|recording|screen_?recording)"
    r"(?:[_\-\s]*\d{0,16})?"
    r"|\d{4,20}"
    r"|[0-9a-f]{16,}"
    r")$",
    re.IGNORECASE,
)

_MIME_EXT_MAP = {
    "video/mp4": ".mp4",
    "video/x-matroska": ".mkv",
    "video/quicktime": ".mov",
    "video/webm": ".webm",
    "video/x-msvideo": ".avi",
    "video/mp2t": ".ts",
    "video/x-flv": ".flv",
    "video/x-m4v": ".m4v",
    "video/3gpp": ".3gp",
}

VIDEO_EXTENSIONS = frozenset(
    {".mp4", ".mkv", ".mov", ".webm", ".avi", ".ts", ".flv", ".m4v", ".3gp", ".mpg", ".mpeg", ".wmv"}
)


def sanitize_filename(name: str) -> str:
    """Clean unsafe filesystem characters while keeping Unicode names readable."""
    cleaned = _ILLEGAL_CHARS_RE.sub("_", name)
    cleaned = _WHITESPACE_RE.sub(" ", cleaned).strip(" .")
    return cleaned or "video"


def guess_extension(mime_type: str | None, fallback: str = ".mp4") -> str:
    """Infer a file extension from a MIME type."""
    if not mime_type:
        return fallback
    normalized = mime_type.split(";", 1)[0].strip().lower()
    if normalized in _MIME_EXT_MAP:
        return _MIME_EXT_MAP[normalized]
    guessed = mimetypes.guess_extension(normalized)
    return guessed or fallback


def _truncate_stem(stem: str, suffix: str, max_bytes: int = 180) -> str:
    """Keep filename safely below the 255-byte Linux limit (leaving room for _N.part)."""
    encoded = stem.encode("utf-8")
    if len(encoded) <= max_bytes:
        return stem
    budget = max(16, max_bytes - len(suffix.encode("utf-8")))
    truncated = encoded[:budget].decode("utf-8", errors="ignore").rstrip(" .")
    return truncated or "video"


def sanitize_subdir_name(name: str) -> str:
    """Clean a single subdirectory name safely (prevents path traversal)."""
    cleaned = _ILLEGAL_CHARS_RE.sub("_", name)
    cleaned = _WHITESPACE_RE.sub(" ", cleaned).replace("..", "_").strip(" ._")
    if not cleaned:
        return "未分类"
    return _truncate_stem(cleaned, "", max_bytes=120)


def is_generic_filename(original_name: str | None) -> bool:
    """Return True if an original filename is missing or generic (e.g. video.mp4, IMG_1234.mp4)."""
    if not original_name or not original_name.strip():
        return True
    stem = Path(original_name.strip()).stem.strip()
    if not stem or len(stem) <= 1:
        return True
    return bool(_GENERIC_STEM_RE.match(stem))


def extract_caption_title(caption: str | None) -> str | None:
    """Extract a clean, human-readable title from a Telegram message caption."""
    if not caption or not caption.strip():
        return None
    fallback_candidate: str | None = None
    for raw_line in caption.splitlines():
        line = _URL_STRIP_RE.sub("", raw_line).strip()
        line = line.lstrip("•·-—=*#📌🎬🔥💥✨👇👉▶► ")
        if not line:
            continue
        cleaned = sanitize_filename(line)
        if not cleaned or cleaned == "video":
            continue
        # Prefer a non-hashtag-only line; keep hashtag line as fallback.
        non_tag = " ".join(tok for tok in line.split() if not tok.startswith("#")).strip()
        if non_tag:
            candidate = sanitize_filename(non_tag)
            if candidate and candidate != "video":
                return candidate
        if fallback_candidate is None:
            fallback_candidate = cleaned
    return fallback_candidate


def build_target_filename(
    original_name: str | None,
    mime_type: str | None,
    msg_id: int,
    now: datetime | None = None,
    caption: str | None = None,
) -> str:
    """Build a safe, extension-guaranteed filename (prefers caption when original name is generic)."""
    default_ext = guess_extension(mime_type)
    parsed_orig = Path(sanitize_filename(Path(original_name.strip()).name)) if (original_name and original_name.strip()) else None
    suffix = (parsed_orig.suffix.lower() if parsed_orig and parsed_orig.suffix else default_ext)

    if parsed_orig is not None and not is_generic_filename(original_name):
        stem = parsed_orig.stem or f"TG_video_{msg_id}"
    else:
        caption_title = extract_caption_title(caption)
        if caption_title:
            stem = caption_title
        elif parsed_orig is not None and parsed_orig.stem:
            stem = parsed_orig.stem
        else:
            ts = (now or datetime.now()).strftime("%Y%m%d_%H%M%S")
            stem = f"TG_{ts}_{msg_id}"

    safe_stem = sanitize_filename(_truncate_stem(stem, suffix))
    return f"{safe_stem}{suffix}"


def build_renamed_filename(
    new_title: str,
    current_filename: str,
    *,
    suffix_index: int | None = None,
) -> str:
    """Build a safe renamed video filename, preserving extension and optional _1/_2 suffix."""
    raw = new_title.strip()
    if not raw:
        raise ValueError("新文件名不能为空")

    current_ext = Path(current_filename).suffix.lower() or ".mp4"
    candidate = Path(raw)
    candidate_ext = candidate.suffix.lower()
    if candidate_ext in VIDEO_EXTENSIONS and candidate.stem.strip():
        stem = candidate.stem.strip()
        suffix = candidate_ext
    else:
        stem = raw
        suffix = current_ext

    index_tag = f"_{suffix_index}" if suffix_index is not None else ""
    safe_stem = sanitize_filename(stem)
    if not safe_stem:
        raise ValueError("新文件名包含的可用字符为空")
    truncated_stem = _truncate_stem(safe_stem, f"{index_tag}{suffix}")
    return f"{truncated_stem}{index_tag}{suffix}"


def _norm_path_key(path: Path) -> str:
    return os.path.normcase(os.path.abspath(str(path)))


def allocate_unique_paths(
    download_dir: Path,
    filename: str,
    reserved_paths: Iterable[Path] | None = None,
) -> tuple[Path, Path]:
    """Return (part_path, final_path) without colliding with existing, in-flight, or reserved paths."""
    download_dir.mkdir(parents=True, exist_ok=True)
    parsed = Path(filename)
    stem = parsed.stem
    suffix = parsed.suffix

    reserved_keys = {_norm_path_key(p) for p in (reserved_paths or ())}

    candidate = download_dir / filename
    counter = 2
    while True:
        part_path = candidate.with_name(f"{candidate.name}.part")
        if (
            not candidate.exists()
            and not part_path.exists()
            and _norm_path_key(candidate) not in reserved_keys
            and _norm_path_key(part_path) not in reserved_keys
        ):
            return part_path, candidate
        candidate = download_dir / f"{stem}_{counter}{suffix}"
        counter += 1


def format_bytes(size: int | float) -> str:
    """Format byte count into human-readable units."""
    value = float(max(0, size))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(value)} B"
            return f"{value:.2f} {unit}"
        value /= 1024.0
    return f"{value:.2f} TB"


def format_duration(seconds: float) -> str:
    """Format seconds into compact mm:ss or hh:mm:ss string."""
    total = max(0, int(seconds))
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours:d}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"
