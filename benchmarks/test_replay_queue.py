"""Model-free regression tests for the replay's decision boundaries."""
import unittest
from replay_queue import Job, replay


class QueueReplayTest(unittest.TestCase):
    def test_fifo_and_oracle_reorder_equal_age(self):
        jobs = [
            Job(0, 1000, ("blocker",), 0),
            Job(10, 800, ("long",), 1),
            Job(20, 50, ("short",), 2),
        ]
        fifo = replay(jobs, "fifo", short_ms=50)
        oracle = replay(jobs, "oracle_aged", short_ms=50)
        self.assertEqual(fifo["makespan_ms"], oracle["makespan_ms"])
        self.assertEqual(oracle["changed_fifo_choices"], 1)
        self.assertEqual(fifo["short_response"]["median_ms"], 1830)
        self.assertEqual(oracle["short_response"]["median_ms"], 1030)

    def test_historical_never_reads_future_service_time(self):
        jobs = [
            Job(0, 1000, ("blocker",), 0),
            Job(10, 800, ("long",), 1),
            Job(20, 50, ("short",), 2),
            Job(2000, 1000, ("blocker",), 3),
            Job(2010, 800, ("long",), 4),
            Job(2020, 50, ("short",), 5),
        ]
        result = replay(jobs, "historical_aged", min_samples=1)
        self.assertEqual(result["choices_with_estimates"], 1)
        self.assertEqual(result["changed_fifo_choices"], 1)

    def test_aging_takes_precedence(self):
        jobs = [
            Job(0, 10000, ("blocker",), 0),
            Job(10, 800, ("long",), 1),
            Job(6000, 50, ("short",), 2),
        ]
        self.assertEqual(replay(jobs, "oracle_aged")["changed_fifo_choices"], 0)


if __name__ == "__main__":
    unittest.main()
