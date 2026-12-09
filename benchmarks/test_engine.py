"""Regression tests for release times and completion metrics (no GPU)."""
from pathlib import Path
import hashlib
import sys
import tempfile
import unittest
from unittest.mock import patch

from engine import LiveTrialError, live_case, median_numeric_metrics, run_case, validate_jobs, file_digest, partition_hashes
from llama_completion import capture, gpu_offload, parse_perf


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
                    self.assertEqual(argv[:6], ["runtime","run","--record","known","--","engine"])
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

    def test_numeric_metrics_are_not_part_of_output_identity(self):
        jobs=[{"id":"a","suffix":".txt","numeric_metrics_suffix":".metrics.json",
               "argv":[sys.executable,"-c","import sys;open(sys.argv[1],'w').write('same');open(sys.argv[1]+'.metrics.json','w').write('{\"decode_per_second\":12.5}')","{output}"]}]
        validate_jobs(jobs,["serial"])
        with tempfile.TemporaryDirectory() as d:
            row=run_case("",jobs,Path(d),"serial",5)["jobs"][0]
        self.assertEqual(row["sha256"],hashlib.sha256(b"same").hexdigest())
        self.assertEqual(row["numeric_metrics"],{"decode_per_second":12.5})
        self.assertEqual(median_numeric_metrics([{"jobs":[row]}]),
                         {"a":{"decode_per_second":{"count":1,"median":12.5}}})

        jobs[0]["numeric_metrics_suffix"]="../secret"
        with self.assertRaises(ValueError):
            validate_jobs(jobs,["serial"])

    def test_llama_phase_metrics_and_first_visible_output(self):
        text=("llama_perf_context_print: prompt eval time = 20.00 ms / 10 tokens\n"
              "llama_perf_context_print: eval time = 100.00 ms / 5 runs\n"
              "llama_perf_context_print: load time = 30.00 ms\n")
        self.assertEqual(parse_perf(text)["decode_per_second"],50)
        with self.assertRaises(ValueError):
            parse_perf("no counters")
        with tempfile.TemporaryDirectory() as d:
            out=Path(d)/"out.txt"
            argv=[sys.executable,"-c","import sys;print('  ',flush=True);print('token',flush=True);sys.stderr.write(sys.argv[1])",text]
            result=capture(argv,out)
            self.assertIn(b"token",out.read_bytes())
            self.assertGreaterEqual(result["process_wall_ms"],result["first_visible_ms"])
            self.assertEqual(result["prompt_tokens"],10)

    def test_gpu_offload_requires_positive_full_layer_count(self):
        self.assertEqual(gpu_offload("load_tensors: offloaded 25/25 layers to GPU"),
                         {"offloaded_layers":25,"total_layers":25})
        for text in ("offloaded 0/25 layers to GPU", "offloaded 3/25 layers to GPU", ""):
            with self.assertRaises(ValueError):
                gpu_offload(text)

    def test_live_case_distinguishes_requested_from_observed_parallelism(self):
        import json
        jobs=[{"label":"a"},{"label":"b"}]
        metrics={"memory_pressure_raw":1,"swapout_pages":10,"swap_used_bytes":0}
        def job(id_,label,start,end):
            return {"id":id_,"state":"succeeded","class":label,"queue_ms":0,"run_ms":100,
                    "started_us":start,"ended_us":end,"broker_evidence":{}}
        done=[job(1,"a",0,100),job(2,"b",100,200)]
        answers=[[],{"profiles":{"a":{},"b":{}}},metrics,metrics,done]
        with patch("engine.subprocess.check_output",side_effect=[json.dumps(x) for x in answers]), patch("engine.run_case",return_value={"jobs":[]}):
            row=live_case("runtime",jobs,Path("."),"broker_parallel",5)
        self.assertEqual(row["requested_jobs"],2)
        self.assertEqual(row["actual_parallel"],1)
        self.assertTrue(row["clean_endpoints"])
        with patch("engine.subprocess.check_output",return_value=json.dumps([{"state":"running"}])):
            with self.assertRaisesRegex(LiveTrialError,"broker_busy"):
                live_case("runtime",jobs,Path("."),"broker_parallel",5)
        done.append(job(3,"a",200,300))
        with patch("engine.subprocess.check_output",side_effect=[json.dumps(x) for x in answers]), patch("engine.run_case",return_value={"jobs":[]}):
            with self.assertRaisesRegex(LiveTrialError,"unexpected_broker_jobs"):
                live_case("runtime",jobs,Path("."),"broker_parallel",5)


class ArtifactHashTest(unittest.TestCase):
    def test_streamed_ranges_match_full_hash_and_reject_size_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "artifact"
            chunks = [b"a" * (1024 * 1024 + 3), b"second", b""]
            data = b"".join(chunks)
            path.write_bytes(data)
            self.assertEqual(file_digest(path), hashlib.sha256(data).hexdigest())
            self.assertEqual(partition_hashes(path, list(map(len, chunks))),
                             [hashlib.sha256(c).hexdigest() for c in chunks])
            for sizes in ([len(data) - 1], [len(data) + 1], [-1]):
                with self.assertRaises(ValueError):
                    partition_hashes(path, sizes)


if __name__ == "__main__":
    unittest.main()
