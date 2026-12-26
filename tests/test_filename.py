"""Unit tests for filename sanitization and path allocation."""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from app.filename import (
    allocate_unique_paths,
    build_renamed_filename,
    build_target_filename,
    extract_caption_title,
    format_bytes,
    format_duration,
    guess_extension,
    is_generic_filename,
    sanitize_filename,
    sanitize_subdir_name,
)


class FilenameTests(unittest.TestCase):
    def test_sanitize_filename_removes_illegal_chars(self) -> None:
        self.assertEqual(sanitize_filename('a/b:c*d?"e<f>g|h.mp4'), "a_b_c_d__e_f_g_h.mp4")
        self.assertEqual(sanitize_filename("   ...   "), "video")

    def test_guess_extension(self) -> None:
        self.assertEqual(guess_extension("video/mp4"), ".mp4")
        self.assertEqual(guess_extension("video/x-matroska"), ".mkv")
        self.assertEqual(guess_extension("video/quicktime; codecs=avc1"), ".mov")
        self.assertEqual(guess_extension(None), ".mp4")

    def test_build_target_filename_preserves_original_or_generates_fallback(self) -> None:
        self.assertEqual(
            build_target_filename("我的电影:1080p.mkv", "video/mp4", 42),
            "我的电影_1080p.mkv",
        )
        self.assertEqual(
            build_target_filename("no_extension", "video/webm", 42),
            "no_extension.webm",
        )
        fixed_now = datetime(2026, 12, 4, 18, 30, 0)
        self.assertEqual(
            build_target_filename(None, "video/mp4", 99, now=fixed_now),
            "TG_20261204_183000_99.mp4",
        )

    def test_build_target_filename_truncates_very_long_names(self) -> None:
        long_name = ("测试视频" * 80) + ".mp4"
        result = build_target_filename(long_name, "video/mp4", 1)
        self.assertTrue(result.endswith(".mp4"))
        self.assertLessEqual(len(result.encode("utf-8")), 190)

    def test_allocate_unique_paths_avoids_existing_and_part_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            part1, final1 = allocate_unique_paths(root, "clip.mp4")
            self.assertEqual(part1, root / "clip.mp4.part")
            self.assertEqual(final1, root / "clip.mp4")

            final1.write_bytes(b"done")
            part2, final2 = allocate_unique_paths(root, "clip.mp4")
            self.assertEqual(part2, root / "clip_2.mp4.part")
            self.assertEqual(final2, root / "clip_2.mp4")

            part2.write_bytes(b"downloading")
            part3, final3 = allocate_unique_paths(root, "clip.mp4")
            self.assertEqual(part3, root / "clip_3.mp4.part")
            self.assertEqual(final3, root / "clip_3.mp4")

    def test_allocate_unique_paths_respects_reserved_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            reserved: set[Path] = set()

            p1, f1 = allocate_unique_paths(root, "album.mp4", reserved_paths=reserved)
            self.assertEqual(f1, root / "album.mp4")
            reserved.update({p1, f1})

            # Even without touching disk, next allocation skips reserved paths.
            p2, f2 = allocate_unique_paths(root, "album.mp4", reserved_paths=reserved)
            self.assertEqual(f2, root / "album_2.mp4")
            reserved.update({p2, f2})

            p3, f3 = allocate_unique_paths(root, "album.mp4", reserved_paths=reserved)
            self.assertEqual(f3, root / "album_3.mp4")

    def test_formatters(self) -> None:
        self.assertEqual(format_bytes(512), "512 B")
        self.assertEqual(format_bytes(2.5 * 1024**3), "2.50 GB")
        self.assertEqual(format_duration(65), "01:05")
        self.assertEqual(format_duration(3661), "1:01:01")

    def test_caption_naming_and_generic_filename_detection(self) -> None:
        self.assertTrue(is_generic_filename(None))
        self.assertTrue(is_generic_filename("video.mp4"))
        self.assertTrue(is_generic_filename("IMG_1234.MOV"))
        self.assertTrue(is_generic_filename("20261220123456.mp4"))
        self.assertFalse(is_generic_filename("Inception_2010_4K_HDR.mp4"))

        # Uses caption when original name is missing or generic
        self.assertEqual(
            build_target_filename(
                "video.mp4",
                "video/mp4",
                10,
                caption="🎬 精选记录片 4K HDR #高清\nhttps://t.me/demo/1",
            ),
            "精选记录片 4K HDR.mp4",
        )
        # Keeps descriptive original filename even if caption exists
        self.assertEqual(
            build_target_filename(
                "Inception_2010_4K_HDR.mp4",
                "video/mp4",
                11,
                caption="别的标题",
            ),
            "Inception_2010_4K_HDR.mp4",
        )
        self.assertIsNone(extract_caption_title("https://t.me/only_url/123"))

    def test_sanitize_subdir_name_blocks_traversal(self) -> None:
        self.assertEqual(sanitize_subdir_name("../secret/dir"), "secret_dir")
        self.assertEqual(sanitize_subdir_name("  动漫收藏  "), "动漫收藏")
        self.assertEqual(sanitize_subdir_name("..."), "未分类")

    def test_build_renamed_filename(self) -> None:
        self.assertEqual(build_renamed_filename("新名字", "old.mkv"), "新名字.mkv")
        # Dots inside title are not mistaken for video extensions
        self.assertEqual(build_renamed_filename("电影.2026.4K", "clip.mp4"), "电影.2026.4K.mp4")
        # Explicit video extension does not duplicate
        self.assertEqual(build_renamed_filename("剧场版.mp4", "clip.mp4"), "剧场版.mp4")
        # Batch suffixing
        self.assertEqual(
            build_renamed_filename("海贼王:剧场版", "clip.mp4", suffix_index=1),
            "海贼王_剧场版_1.mp4",
        )
        self.assertEqual(
            build_renamed_filename("海贼王.mkv", "clip.mp4", suffix_index=2),
            "海贼王_2.mkv",
        )
        with self.assertRaises(ValueError):
            build_renamed_filename("   ", "clip.mp4")


if __name__ == "__main__":
    unittest.main()
