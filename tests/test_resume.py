"""Unit tests for chunk-bitmap resume state and orphan .part cleanup."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.resume import (
    ResumeBitmap,
    can_resume_sequential,
    cleanup_orphan_parts,
    cleanup_part_files,
    get_resumed_bytes,
    matches_part_owner,
    meta_path_for,
    save_sequential_meta,
)


class ResumeBitmapTests(unittest.TestCase):
    def test_bitmap_save_load_and_completed_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            part_path = Path(tmp) / "movie.mp4.part"
            meta_path = meta_path_for(part_path)
            # 1200 bytes with 500-byte chunks -> 3 parts: 500, 500, 200
            bm = ResumeBitmap(file_unique_id="doc_42", file_size=1200, chunk_size=500)
            self.assertEqual(bm.total_parts, 3)
            self.assertEqual(bm.pending_parts(), [0, 1, 2])
            self.assertEqual(bm.completed_bytes(), 0)

            bm.mark_done(0)
            bm.mark_done(2)  # last partial chunk = 200 bytes
            self.assertEqual(bm.completed_bytes(), 700)
            self.assertEqual(bm.pending_parts(), [1])
            bm.save(meta_path)

            loaded = ResumeBitmap.load(meta_path, file_unique_id="doc_42", file_size=1200, chunk_size=500)
            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertEqual(loaded.pending_parts(), [1])
            self.assertEqual(loaded.completed_bytes(), 700)

            # Mismatched file_unique_id or size returns None
            self.assertIsNone(
                ResumeBitmap.load(meta_path, file_unique_id="other", file_size=1200, chunk_size=500)
            )
            self.assertIsNone(
                ResumeBitmap.load(meta_path, file_unique_id="doc_42", file_size=9999, chunk_size=500)
            )

    def test_matches_part_owner_and_sequential_meta(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            part_path = Path(tmp) / "clip.mp4.part"
            meta_path = meta_path_for(part_path)
            part_path.write_bytes(b"1234")
            save_sequential_meta(meta_path, file_unique_id="u1", file_size=1000)

            self.assertTrue(can_resume_sequential(meta_path, file_unique_id="u1", file_size=1000))
            self.assertFalse(can_resume_sequential(meta_path, file_unique_id="u2", file_size=1000))
            self.assertTrue(matches_part_owner(part_path, file_unique_id="u1", file_size=1000))

            freed = cleanup_part_files(part_path)
            self.assertGreater(freed, 4)
            self.assertFalse(part_path.exists())
            self.assertFalse(meta_path.exists())

    def test_cleanup_orphan_parts_preserves_protected_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sub = root / "频道A"
            sub.mkdir()

            keep_part = root / "active.mp4.part"
            keep_meta = meta_path_for(keep_part)
            keep_part.write_bytes(b"a" * 100)
            keep_meta.write_text("{}", encoding="utf-8")

            orphan_part = sub / "dead.mp4.part"
            orphan_meta = meta_path_for(orphan_part)
            orphan_part.write_bytes(b"b" * 200)
            orphan_meta.write_text("{}", encoding="utf-8")

            finished_video = root / "done.mp4"
            finished_video.write_bytes(b"c" * 300)

            deleted_cnt, freed_bytes = cleanup_orphan_parts(root, {keep_part})
            self.assertEqual(deleted_cnt, 2)
            self.assertEqual(freed_bytes, 202)
            self.assertTrue(keep_part.exists())
            self.assertTrue(keep_meta.exists())
            self.assertTrue(finished_video.exists())
            self.assertFalse(orphan_part.exists())
            self.assertFalse(orphan_meta.exists())

    def test_get_resumed_bytes_handles_sparse_parallel_file_and_sequential(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            part_path = Path(tmp) / "sparse.mp4.part"
            meta_path = meta_path_for(part_path)

            # Simulate a sparse file where only the last 500-byte chunk was written at offset 1500.
            with open(part_path, "wb") as fp:
                fp.seek(1500)
                fp.write(b"x" * 500)

            bm = ResumeBitmap(file_unique_id="doc_sparse", file_size=2000, chunk_size=500)
            bm.mark_done(3)
            bm.save(meta_path)

            self.assertEqual(part_path.stat().st_size, 2000)
            self.assertEqual(
                get_resumed_bytes(part_path, file_unique_id="doc_sparse", file_size=2000, chunk_size=500),
                500,
            )
            self.assertEqual(
                get_resumed_bytes(part_path, file_unique_id="wrong_id", file_size=2000, chunk_size=500),
                0,
            )

            # Sequential mode falls back to actual file length (clamped to file_size).
            seq_part = Path(tmp) / "seq.mp4.part"
            seq_meta = meta_path_for(seq_part)
            seq_part.write_bytes(b"a" * 750)
            save_sequential_meta(seq_meta, file_unique_id="doc_seq", file_size=2000)
            self.assertEqual(
                get_resumed_bytes(seq_part, file_unique_id="doc_seq", file_size=2000, chunk_size=500),
                750,
            )


if __name__ == "__main__":
    unittest.main()
