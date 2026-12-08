"""Broker timeline aggregation does not count adjacent or empty intervals as overlap."""
import unittest
from broker import peak_parallel


class PeakParallelTest(unittest.TestCase):
    def test_intervals(self):
        jobs = [{"started_us": a, "ended_us": b} for a,b in [(0,10),(1,4),(4,10),(6,6),(10,15)]]
        self.assertEqual(peak_parallel(jobs), 2)
        self.assertEqual(peak_parallel([{"started_us": 1, "ended_us": 1}]), 0)
        self.assertIsNone(peak_parallel([{"started_us": None, "ended_us": 2}]))


if __name__ == "__main__":
    unittest.main()
