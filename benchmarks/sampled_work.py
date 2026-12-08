#!/usr/bin/env python3
"""Validate sampled I/O and CPU counters using CPU-only workloads."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

WORK = """import fcntl,os,sys,time
mode,path=sys.argv[1:]
if mode=='io':
    with open(path,'wb',buffering=0) as f:
        fcntl.fcntl(f,fcntl.F_NOCACHE,1)
        block=b'x'*1048576
        for _ in range(8):f.write(block)
        os.fsync(f.fileno())
    with open(path,'rb',buffering=0) as f:
        fcntl.fcntl(f,fcntl.F_NOCACHE,1)
        while f.read(1048576):pass
elif mode=='cpu':
    end=time.process_time()+.25
    while time.process_time()<end:pass
time.sleep(.8)
"""


def measure(runtime):
    with tempfile.TemporaryDirectory(prefix="air-work-observe-") as d:
        env = {**os.environ, "AI_RUNTIME_STATE_DIR": d}
        def metrics():
            return json.loads(subprocess.check_output([runtime, "metrics", "--samples", "1"], env=env))
        before = metrics()
        for _ in range(3):
            for mode in ("sleep", "cpu", "io"):
                subprocess.run([runtime, "direct", "--resource", "cpu", "--record",
                                "work-probe-"+mode, "--", "/usr/bin/python3", "-c",
                                WORK, mode, str(Path(d)/"data.bin")], env=env, check=True)
                (Path(d)/"data.bin").unlink(missing_ok=True)
        after = metrics()
        rows = []
        for path in sorted((Path(d)/"history").glob("*.json")):
            row = json.loads(path.read_text())
            assert row["state"] == "succeeded" and row["tree_footprint"]["work_samples"] > 0
            rows.append({k: row[k] for k in ("label", "run_ms", "state", "tree_footprint",
                                            "at_start", "during_run")})
        assert len(rows) == 9
        for row in rows:
            w = row["tree_footprint"]["sampled_work"]
            if row["label"] == "work-probe-io":
                assert w["disk_read_bytes"] >= 8*1048576 and w["disk_write_bytes"] >= 8*1048576
            if row["label"] == "work-probe-cpu":
                assert 250_000_000 <= w["cpu_ns"] <= 1_000_000_000
        report = json.loads(subprocess.check_output([runtime, "history"], env=env))
        return {"workload": "sleep / 250ms CPU work / 8MiB file write and read with F_NOCACHE; CPU only",
                "external_gpu_load_controlled": False,
                "metrics_before": before, "metrics_after": after, "runs": rows,
                "summary": {g["label"]: g["successful_sampled_work"] for g in report["groups"]}}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    args = p.parse_args()
    print(json.dumps(measure(str(args.runtime.resolve())), indent=2))
