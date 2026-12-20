"""Unit tests for time-window speed scheduler."""

import sys
import unittest
from datetime import time as dt_time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.scheduler import SpeedSchedule, parse_schedule_args


class SpeedSchedulerTests(unittest.TestCase):
    def test_parse_and_overnight_window(self) -> None:
        sched = parse_schedule_args("20:00-01:00 2M")
        self.assertEqual(sched.start_hhmm, "20:00")
        self.assertEqual(sched.end_hhmm, "01:00")
        self.assertEqual(sched.window_limit_bps, 2 * 1024 * 1024)
        self.assertEqual(sched.other_limit_bps, 0)

        self.assertTrue(sched.is_in_window(dt_time(20, 0)))
        self.assertTrue(sched.is_in_window(dt_time(23, 59)))
        self.assertTrue(sched.is_in_window(dt_time(0, 30)))
        self.assertFalse(sched.is_in_window(dt_time(1, 0)))
        self.assertFalse(sched.is_in_window(dt_time(12, 0)))
        self.assertEqual(sched.target_limit_bps(dt_time(22, 15)), 2 * 1024 * 1024)
        self.assertEqual(sched.target_limit_bps(dt_time(3, 0)), 0)

    def test_daytime_window_with_other_limit(self) -> None:
        sched = parse_schedule_args("09:00-18:30 1.5M 10M")
        self.assertTrue(sched.is_in_window(dt_time(9, 0)))
        self.assertTrue(sched.is_in_window(dt_time(18, 29)))
        self.assertFalse(sched.is_in_window(dt_time(18, 30)))
        self.assertFalse(sched.is_in_window(dt_time(8, 59)))
        self.assertEqual(sched.target_limit_bps(dt_time(10, 0)), int(round(1.5 * 1024 * 1024)))
        self.assertEqual(sched.target_limit_bps(dt_time(22, 0)), 10 * 1024 * 1024)

    def test_json_round_trip(self) -> None:
        sched = parse_schedule_args("21:30-07:00 800K 0")
        restored = SpeedSchedule.from_json(sched.to_json())
        self.assertEqual(restored, sched)
        self.assertIsNone(SpeedSchedule.from_json("not-json"))

    def test_invalid_schedule_inputs(self) -> None:
        for bad in ("20:00", "25:00-01:00 2M", "20:00-20:00 2M", "20:00-01:00 badunit", "20:00-01:00 2M 3M 4M"):
            with self.assertRaises(ValueError, msg=f"Should fail for {bad!r}"):
                parse_schedule_args(bad)


if __name__ == "__main__":
    unittest.main()
