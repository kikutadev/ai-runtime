#!/usr/bin/env python3
"""Compare per-job and shared host sampling, without GPU computation."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import time

from broker import server, rpc, peak_parallel


def thread_count(pid):
    return len(subprocess.check_output(
        ["ps", "-M", "-p", str(pid), "-o", "pid"], text=True).splitlines()) - 1


def trial(runtime, version):
    policy = {"admission": "memory_first", "max_gpu_jobs": 6,
              "memory_budget_mib": 768, "reserve_free_mib": 0,
              "cache_credit_pct": 25, "profiles": {"probe": {
                  "solo_ms": 4000, "peak_mib": 64, "max_cohort_jobs": 6}},
              "groups": []}
    with server(runtime, policy) as (path, env, proc):
        def metrics():
            return json.loads(subprocess.check_output(
                [runtime, "metrics", "--samples", "1"], env=env))
        before = metrics()
        if before["memory_pressure_raw"] != 1:
            raise RuntimeError("normal pressure required")
        idle = thread_count(proc.pid)
        ids = [rpc(path, {"op": "submit",
                         "argv": ["/bin/sh", "-c", "sleep 3; printf ok"],
                         "cwd": os.getcwd(), "resource": "gpu",
                         "priority": 0, "class": "probe"})["id"] for _ in range(6)]
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            if all(j["state"] == "running" for j in rpc(path, {"op": "jobs"})):
                break
            time.sleep(.03)
        else:
            raise RuntimeError("did not reach six")
        time.sleep(.15)
        active = [thread_count(proc.pid) for _ in range(3)]
        rss = int(subprocess.check_output(
            ["ps", "-p", str(proc.pid), "-o", "rss="], text=True))
        done = [rpc(path, {"op": "wait", "id": i}) for i in ids]
        assert peak_parallel(done) == 6
        assert all(j["state"] == "succeeded" and
                   Path(j["stdout"]).read_bytes() == b"ok" for j in done)
        after = metrics()
        assert after["memory_pressure_raw"] == 1
        assert after["swapout_pages"] == before["swapout_pages"]
        assert after["swap_used_bytes"] <= before["swap_used_bytes"]
        records = [json.loads(p.read_text()) for p in
                   Path(env["AI_RUNTIME_STATE_DIR"], "history").glob("*.json")]
        assert len(records) == 6 and all(r["state"] == "succeeded" and
                                        r["during_run"]["samples"] >= 3 for r in records)
        time.sleep(.1)
        return {"version": version, "idle_threads": idle, "active_threads": active,
                "active_rss_kib": rss, "after_threads": thread_count(proc.pid),
                "actual_parallel": peak_parallel(done),
                "job_samples": [r["during_run"]["samples"] for r in records],
                "run_ms": [j["run_ms"] for j in done],
                "pressure_before": before["memory_pressure_raw"],
                "pressure_after": after["memory_pressure_raw"],
                "swapout_delta": after["swapout_pages"] - before["swapout_pages"],
                "swap_bytes_delta": after["swap_used_bytes"] - before["swap_used_bytes"]}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--before", type=Path, required=True)
    p.add_argument("--after", type=Path, required=True)
    a = p.parse_args()
    binaries = {k: str(getattr(a, k).resolve(strict=True)) for k in ("before", "after")}
    rows = [trial(binaries[v], v) for v in
            ("before", "after", "after", "before", "before", "after")]
    summary = {v: {"median_active_threads": statistics.median(
                       t for r in rows if r["version"] == v for t in r["active_threads"]),
                   "median_active_rss_kib": statistics.median(
                       r["active_rss_kib"] for r in rows if r["version"] == v)}
               for v in binaries}
    print(json.dumps({"workload": "CPU sleep with GPU tags, isolated broker; no GPU inference",
                      "external_gpu_load_controlled": False, "trials": rows,
                      "summary": summary}, indent=2))


if __name__ == "__main__":
    main()
