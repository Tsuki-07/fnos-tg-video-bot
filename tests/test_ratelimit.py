"""Unit tests for speed limit parsing and AsyncRateLimiter."""

import asyncio
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.ratelimit import AsyncRateLimiter, format_speed_limit, parse_speed_limit


class SpeedLimitParsingTests(unittest.TestCase):
    def test_parse_unlimited_values(self) -> None:
        for raw in ("0", "0M", "0KB/s", "off", "NONE", "unlimited", "不限速", "关闭", "取消"):
            self.assertEqual(parse_speed_limit(raw), 0, msg=f"Failed for {raw!r}")

    def test_parse_byte_units_and_bare_numbers(self) -> None:
        self.assertEqual(parse_speed_limit("5M"), 5 * 1024 * 1024)
        self.assertEqual(parse_speed_limit("5mb"), 5 * 1024 * 1024)
        self.assertEqual(parse_speed_limit("5 MB/s"), 5 * 1024 * 1024)
        self.assertEqual(parse_speed_limit("2.5M"), int(round(2.5 * 1024 * 1024)))
        self.assertEqual(parse_speed_limit("5"), 5 * 1024 * 1024)
        self.assertEqual(parse_speed_limit("800K"), 800 * 1024)
        self.assertEqual(parse_speed_limit("800kb/s"), 800 * 1024)
        self.assertEqual(parse_speed_limit("1G"), 1024 * 1024 * 1024)
        self.assertEqual(parse_speed_limit("4096B"), 4096)

    def test_parse_bit_units(self) -> None:
        self.assertEqual(parse_speed_limit("40Mbps"), 5_000_000)
        self.assertEqual(parse_speed_limit("800kbps"), 100_000)

    def test_parse_invalid_values(self) -> None:
        for bad in ("", "   ", "-5M", "abc", "5X", "500B", "0.5K"):
            with self.assertRaises(ValueError, msg=f"Should fail for {bad!r}"):
                parse_speed_limit(bad)

    def test_format_speed_limit(self) -> None:
        self.assertEqual(format_speed_limit(0), "不限速")
        self.assertEqual(format_speed_limit(5 * 1024 * 1024, include_mbps=False), "5.00 MB/s")
        formatted = format_speed_limit(5 * 1024 * 1024)
        self.assertIn("5.00 MB/s", formatted)
        self.assertIn("Mbps", formatted)


class AsyncRateLimiterTests(unittest.IsolatedAsyncioTestCase):
    async def test_unlimited_fast_path(self) -> None:
        limiter = AsyncRateLimiter(0)
        start = time.monotonic()
        for _ in range(20):
            await limiter.acquire(512 * 1024)
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 0.05)

    async def test_chunk_larger_than_burst_paces_accurately(self) -> None:
        # 200 KB/s limit with max_burst=50 KB; acquiring 100 KB should take ~0.50s (no burst clamp loss).
        limiter = AsyncRateLimiter(200_000, max_burst_bytes=50_000)
        start = time.monotonic()
        await limiter.acquire(100_000)
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.42)
        self.assertLess(elapsed, 0.85)

    async def test_shared_cap_across_concurrent_workers(self) -> None:
        # 4 concurrent workers each requesting 25 KB = 100 KB total under 200 KB/s -> ~0.50s total.
        limiter = AsyncRateLimiter(200_000, max_burst_bytes=20_000)
        start = time.monotonic()
        await asyncio.gather(*(limiter.acquire(25_000) for _ in range(4)))
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.42)
        self.assertLess(elapsed, 0.85)

    async def test_hot_disable_wakes_sleeping_worker_immediately(self) -> None:
        # Very slow limit (10 KB/s) for 100 KB would take 10s, but disabling after 0.1s wakes immediately.
        limiter = AsyncRateLimiter(10_000, max_burst_bytes=5_000)

        async def disable_soon() -> None:
            await asyncio.sleep(0.1)
            limiter.set_limit(0)

        start = time.monotonic()
        await asyncio.gather(limiter.acquire(100_000), disable_soon())
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 0.5)
        self.assertEqual(limiter.limit_bps, 0)

    async def test_hot_increase_speeds_up_active_wait(self) -> None:
        # Initially 10 KB/s for 100 KB (10s), raised to 1 MB/s after 0.1s -> finishes quickly (~0.2s).
        limiter = AsyncRateLimiter(10_000, max_burst_bytes=5_000)

        async def raise_soon() -> None:
            await asyncio.sleep(0.1)
            limiter.set_limit(1_000_000)

        start = time.monotonic()
        await asyncio.gather(limiter.acquire(100_000), raise_soon())
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.12)
        self.assertLess(elapsed, 0.6)

    async def test_cancellation_does_not_corrupt_limiter(self) -> None:
        limiter = AsyncRateLimiter(10_000, max_burst_bytes=5_000)
        task = asyncio.create_task(limiter.acquire(100_000))
        await asyncio.sleep(0.05)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        # Subsequent acquire after disabling should complete immediately without deadlocking.
        limiter.set_limit(0)
        await asyncio.wait_for(limiter.acquire(100_000), timeout=0.2)

    async def test_pause_and_resume_even_when_unlimited(self) -> None:
        limiter = AsyncRateLimiter(0)
        limiter.pause()
        self.assertTrue(limiter.is_paused)

        async def resume_soon() -> None:
            await asyncio.sleep(0.15)
            limiter.resume()

        start = time.monotonic()
        await asyncio.gather(limiter.acquire(512 * 1024), resume_soon())
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.12)
        self.assertFalse(limiter.is_paused)


if __name__ == "__main__":
    unittest.main()
