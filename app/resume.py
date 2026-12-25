"""Chunk-bitmap resume metadata and orphan .part file cleanup helpers."""

from __future__ import annotations

import base64
import json
import os
from pathlib import Path


def meta_path_for(part_path: Path) -> Path:
    """Return sidecar metadata path for a .part file."""
    return part_path.with_name(f"{part_path.name}.meta")


def cleanup_part_files(part_path: Path) -> int:
    """Delete a .part file and its sidecar metadata files, returning total freed bytes."""
    freed = 0
    candidates = (
        part_path,
        meta_path_for(part_path),
        part_path.with_name(f"{part_path.name}.meta.tmp"),
    )
    for path in candidates:
        try:
            if path.exists():
                freed += path.stat().st_size
                path.unlink()
        except OSError:
            pass
    return freed


def cleanup_orphan_parts(download_dir: Path, keep_part_paths: set[Path] | None = None) -> tuple[int, int]:
    """Remove leftover .part/.part.meta files under download_dir not in keep_part_paths.

    Returns (deleted_file_count, freed_bytes).
    """
    if not download_dir.exists():
        return 0, 0

    protected: set[Path] = set()
    for path in keep_part_paths or ():
        try:
            resolved = path.resolve()
        except OSError:
            resolved = path
        protected.add(resolved)
        protected.add(meta_path_for(resolved))
        protected.add(resolved.with_name(f"{resolved.name}.meta.tmp"))

    deleted_count = 0
    freed_bytes = 0
    for root, _, filenames in os.walk(download_dir):
        root_path = Path(root)
        for name in filenames:
            if not (name.endswith(".part") or name.endswith(".part.meta") or name.endswith(".part.meta.tmp")):
                continue
            full = root_path / name
            try:
                resolved = full.resolve()
            except OSError:
                resolved = full
            if resolved in protected:
                continue
            try:
                size = full.stat().st_size
                full.unlink()
                deleted_count += 1
                freed_bytes += size
            except OSError:
                continue

    return deleted_count, freed_bytes


class ResumeBitmap:
    """Compact bitset tracking completed fixed-size chunks for resumable parallel downloads."""

    def __init__(
        self,
        *,
        file_unique_id: str,
        file_size: int,
        chunk_size: int,
        bits: bytearray | None = None,
    ) -> None:
        if file_size < 0:
            raise ValueError(f"file_size 不能为负数: {file_size}")
        if chunk_size <= 0:
            raise ValueError(f"chunk_size 必须大于 0: {chunk_size}")
        self.file_unique_id = str(file_unique_id)
        self.file_size = int(file_size)
        self.chunk_size = int(chunk_size)
        self.total_parts = (self.file_size + self.chunk_size - 1) // self.chunk_size if self.file_size > 0 else 0
        byte_len = (self.total_parts + 7) // 8
        if bits is not None:
            if len(bits) != byte_len:
                raise ValueError(f"位图长度不匹配：期望 {byte_len}，实际 {len(bits)}")
            self._bits = bytearray(bits)
        else:
            self._bits = bytearray(byte_len)

    def is_done(self, part_idx: int) -> bool:
        if not (0 <= part_idx < self.total_parts):
            return False
        return bool(self._bits[part_idx // 8] & (1 << (part_idx % 8)))

    def mark_done(self, part_idx: int) -> None:
        if 0 <= part_idx < self.total_parts:
            self._bits[part_idx // 8] |= 1 << (part_idx % 8)

    def pending_parts(self) -> list[int]:
        return [idx for idx in range(self.total_parts) if not self.is_done(idx)]

    def completed_part_count(self) -> int:
        return sum(1 for idx in range(self.total_parts) if self.is_done(idx))

    def completed_bytes(self) -> int:
        if self.total_parts == 0:
            return 0
        total = 0
        last_idx = self.total_parts - 1
        last_chunk_size = self.file_size - last_idx * self.chunk_size
        for idx in range(self.total_parts):
            if self.is_done(idx):
                total += last_chunk_size if idx == last_idx else self.chunk_size
        return total

    def save(self, meta_path: Path) -> None:
        """Atomically persist bitmap metadata to disk."""
        payload = {
            "v": 1,
            "mode": "parallel",
            "file_unique_id": self.file_unique_id,
            "file_size": self.file_size,
            "chunk_size": self.chunk_size,
            "bits_b64": base64.b64encode(bytes(self._bits)).decode("ascii"),
        }
        tmp_path = meta_path.with_name(f"{meta_path.name}.tmp")
        tmp_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp_path, meta_path)

    @classmethod
    def load(
        cls,
        meta_path: Path,
        *,
        file_unique_id: str,
        file_size: int,
        chunk_size: int,
    ) -> ResumeBitmap | None:
        """Load and validate an existing bitmap metadata file, returning None if invalid or mismatched."""
        if not meta_path.exists():
            return None
        try:
            data = json.loads(meta_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict) or data.get("mode") != "parallel":
                return None
            if (
                str(data.get("file_unique_id")) != str(file_unique_id)
                or int(data.get("file_size", -1)) != int(file_size)
                or int(data.get("chunk_size", -1)) != int(chunk_size)
            ):
                return None
            raw_bits = base64.b64decode(str(data["bits_b64"]))
            return cls(
                file_unique_id=file_unique_id,
                file_size=file_size,
                chunk_size=chunk_size,
                bits=bytearray(raw_bits),
            )
        except Exception:
            return None


def save_sequential_meta(meta_path: Path, *, file_unique_id: str, file_size: int) -> None:
    """Persist marker metadata for sequential offset-resumable downloads."""
    payload = {
        "v": 1,
        "mode": "sequential",
        "file_unique_id": str(file_unique_id),
        "file_size": int(file_size),
    }
    tmp_path = meta_path.with_name(f"{meta_path.name}.tmp")
    tmp_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp_path, meta_path)


def can_resume_sequential(meta_path: Path, *, file_unique_id: str, file_size: int) -> bool:
    """Return True if meta_path matches an active sequential partial download."""
    if not meta_path.exists():
        return False
    try:
        data = json.loads(meta_path.read_text(encoding="utf-8"))
        return (
            isinstance(data, dict)
            and data.get("mode") == "sequential"
            and str(data.get("file_unique_id")) == str(file_unique_id)
            and int(data.get("file_size", -1)) == int(file_size)
        )
    except Exception:
        return False


def matches_part_owner(part_path: Path, *, file_unique_id: str, file_size: int) -> bool:
    """Return True if part_path + its .meta file belong to the same Telegram file."""
    meta_path = meta_path_for(part_path)
    if not (part_path.exists() and meta_path.exists()):
        return False
    try:
        data = json.loads(meta_path.read_text(encoding="utf-8"))
        return (
            isinstance(data, dict)
            and str(data.get("file_unique_id")) == str(file_unique_id)
            and int(data.get("file_size", -1)) == int(file_size)
        )
    except Exception:
        return False


def get_resumed_bytes(
    part_path: Path,
    *,
    file_unique_id: str,
    file_size: int,
    chunk_size: int = 512 * 1024,
) -> int:
    """Return actual downloaded bytes on disk, safe for sparse parallel .part files.

    For parallel downloads, reads exact completed bytes from the chunk bitmap instead
    of ``stat().st_size`` (which reports full logical size as soon as the last chunk lands).
    """
    if not part_path.exists():
        return 0
    meta_path = meta_path_for(part_path)
    bitmap = ResumeBitmap.load(
        meta_path,
        file_unique_id=file_unique_id,
        file_size=file_size,
        chunk_size=chunk_size,
    )
    if bitmap is not None:
        return bitmap.completed_bytes()
    if can_resume_sequential(meta_path, file_unique_id=file_unique_id, file_size=file_size):
        try:
            size = part_path.stat().st_size
        except OSError:
            return 0
        return min(file_size, size) if file_size > 0 else size
    return 0
