"""Regression tests for release times and completion metrics (no GPU)."""
from pathlib import Path
import hashlib
import sys
import tempfile
import unittest

from engine import run_case


class EngineBenchmarkTest(unittest.TestCase):
    def test_staggered_arrivals_and_hashes(self):
        jobs = [
            {"id": "long", "suffix": ".txt", "arrival_ms": 0,
             "argv": [sys.executable, "-c",
                      "import time,sys;time.sleep(.25);open(sys.argv[1],'w').write('long')",
                      "{output}"]},
            {"id": "short", "suffix": ".txt", "arrival_ms": 50,
             "argv": [sys.executable, "-c",
                      "import sys;open(sys.argv[1],'w').write('short')", "{output}"]},
        ]
        results = {}
        for mode in ("serial", "parallel"):
            with tempfile.TemporaryDirectory() as d:
                results[mode] = run_case("", jobs, Path(d), mode, 5)
        serial = {r["id"]: r for r in results["serial"]["jobs"]}
        parallel = {r["id"]: r for r in results["parallel"]["jobs"]}
        self.assertGreaterEqual(parallel["short"]["launch_ms"], 50)
        self.assertGreaterEqual(serial["short"]["launch_ms"], serial["long"]["completed_ms"])
        self.assertEqual(serial["short"]["sha256"], hashlib.sha256(b"short").hexdigest())
        self.assertEqual(serial["short"]["sha256"], parallel["short"]["sha256"])
        for result in results.values():
            self.assertEqual(result["makespan_ms"], max(r["completed_ms"] for r in result["jobs"]))
            self.assertGreaterEqual(result["wall_ms_including_hash"], result["makespan_ms"])


if __name__ == "__main__":
    unittest.main()
