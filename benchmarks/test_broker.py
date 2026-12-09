"""Broker timeline aggregation does not count adjacent or empty intervals as overlap."""
import unittest
from broker import peak_parallel, clean


class PeakParallelTest(unittest.TestCase):
    def test_intervals(self):
        jobs = [{"started_us": a, "ended_us": b} for a,b in [(0,10),(1,4),(4,10),(6,6),(10,15)]]
        self.assertEqual(peak_parallel(jobs), 2)
        self.assertEqual(peak_parallel([{"started_us": 1, "ended_us": 1}]), 0)
        self.assertIsNone(peak_parallel([{"started_us": None, "ended_us": 2}]))


class CleanTrialTest(unittest.TestCase):
    def test_missing_swap_counters_are_not_clean(self):
        before = {"memory_pressure_raw": 1, "swapout_pages": 10, "swap_used_bytes": 20}
        after = dict(before)
        record = {"during_run": {"max_pressure_raw": 1, "first_swapout_pages": 10, "max_swapout_pages": 10}}
        self.assertTrue(clean(before, after, record))
        self.assertFalse(clean(dict(before, swapout_pages=None), dict(after, swapout_pages=None), record))
        self.assertFalse(clean(before, after, {"during_run": {"max_pressure_raw": 1}}))
        self.assertFalse(clean(before, dict(after, swap_used_bytes=21), record))


if __name__ == "__main__":
    unittest.main()
