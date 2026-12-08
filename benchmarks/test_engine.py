"""Regression tests for release times and completion metrics (no GPU)."""
from pathlib import Path
import hashlib
import sys
import tempfile
import unittest
from unittest.mock import patch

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

    def test_broker_modes_use_shared_state_and_record_label(self):
        jobs = [{"id":"a","label":"known","suffix":".txt","argv":["engine","{output}"]}]
        for mode in ("broker_serial","broker_parallel"):
            with tempfile.TemporaryDirectory() as d, patch.dict("os.environ", {"AI_RUNTIME_STATE_DIR":"/example/shared","AI_RUNTIME_GPU_LEASE_HELD":"1"}):
                def fake(argv, env, timeout, broker=False):
                    self.assertEqual(argv[:7], ["runtime","run","--record","known","--","/usr/bin/time","-l"])
                    self.assertEqual(env["AI_RUNTIME_STATE_DIR"],"/example/shared")
                    self.assertNotIn("AI_RUNTIME_GPU_LEASE_HELD",env)
                    self.assertTrue(broker)
                    Path(argv[-1]).write_text("output")
                    return {"wall_ms":1,"peak_rss_bytes":None,"peak_footprint_bytes":None}
                with patch("engine.timed",side_effect=fake):
                    row=run_case("runtime",jobs,Path(d),mode,5)
                    self.assertEqual(row["jobs"][0]["sha256"],hashlib.sha256(b"output").hexdigest())

    def test_multiple_artifacts_have_individual_hashes_and_stable_identity(self):
        jobs = [{"id":"multi","suffix":".out","artifact_suffixes":["-a.f32","-b.json"],
                 "argv":[sys.executable,"-c",
                         "import sys;open(sys.argv[1]+'-a.f32','wb').write(b'a');open(sys.argv[1]+'-b.json','wb').write(b'bc')",
                         "{output}"]}]
        rows=[]
        for _ in range(2):
            with tempfile.TemporaryDirectory() as d:
                rows.append(run_case("",jobs,Path(d),"serial",5)["jobs"][0])
        self.assertEqual(rows[0]["sha256"],rows[1]["sha256"])
        self.assertEqual(rows[0]["artifact_bytes"],3)
        self.assertEqual(rows[0]["artifacts"][0]["sha256"],hashlib.sha256(b"a").hexdigest())
        self.assertEqual(rows[0]["artifacts"][1]["sha256"],hashlib.sha256(b"bc").hexdigest())
        jobs[0]["artifact_suffixes"].append("-missing.f32")
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(FileNotFoundError):
                run_case("",jobs,Path(d),"serial",5)


if __name__ == "__main__":
    unittest.main()
