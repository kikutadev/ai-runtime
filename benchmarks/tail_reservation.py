#!/usr/bin/env python3
"""Compare cooperative tail release with full-lifetime reservation.

CPU mmap and sleep are tagged GPU solely to exercise broker admission.
The memory is really allocated and unmapped, but no GPU work is performed.
"""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys

from broker import server, rpc, peak_parallel

LEADER = """import mmap, os, pathlib, time
buf = mmap.mmap(-1, 96 * 1024 * 1024)
for i in range(0, len(buf), 4096):
    buf[i] = 1
time.sleep(.45)
buf.close()
signal = os.environ.get("AI_RUNTIME_MEMORY_TAIL_SIGNAL")
if signal:
    pathlib.Path(signal).touch(mode=0o600, exist_ok=False)
time.sleep(1.5)
print("leader")
"""


def trial(runtime, release):
    profile = {"solo_ms": 2200, "peak_mib": 512}
    if release:
        profile["tail_peak_mib"] = 64
    policy = {"admission": "memory_first", "max_gpu_jobs": 2,
              "memory_budget_mib": 640, "reserve_free_mib": 0,
              "cache_credit_pct": 25, "profiles": {
                  "leader": profile, "peer": {"solo_ms": 800, "peak_mib": 256}},
              "groups": []}
    with server(runtime, policy) as (path, env, _):
        def metrics():
            return json.loads(subprocess.check_output(
                [runtime, "metrics", "--samples", "1"], env=env))
        before = metrics()
        if before["memory_pressure_raw"] != 1:
            raise RuntimeError("normal memory pressure required")
        def submit(label, argv):
            return rpc(path, {"op": "submit", "argv": argv,
                        "cwd": os.getcwd(), "resource": "gpu", "priority": 0,
                        "class": label})["id"]
        leader = submit("leader", [sys.executable, "-c", LEADER])
        peer = submit("peer", ["/bin/sh", "-c", "sleep .8; printf peer"])
        jobs = [rpc(path, {"op": "wait", "id": i}) for i in (leader, peer)]
        assert all(j["state"] == "succeeded" for j in jobs)
        assert [Path(j["stdout"]).read_bytes() for j in jobs] == [b"leader\n", b"peer"]
        actual = peak_parallel(jobs)
        after = metrics()
        clean = (before["memory_pressure_raw"] == after["memory_pressure_raw"] == 1
                 and before["swapout_pages"] == after["swapout_pages"]
                 and after["swap_used_bytes"] <= before["swap_used_bytes"])
        records = [json.loads(f.read_text()) for f in Path(env["AI_RUNTIME_STATE_DIR"], "history").glob("*.json")]
        assert len(records) == 2
        clean = clean and all(r["during_run"]["max_pressure_raw"] == 1
                              and r["during_run"]["max_swapout_pages"] == r["during_run"]["first_swapout_pages"]
                              for r in records)
        return {"release": release, "actual_parallel": actual, "clean": clean,
                "makespan_ms": (max(j["ended_us"] for j in jobs)-min(j["submitted_us"] for j in jobs))/1000,
                "swapout_delta": after["swapout_pages"]-before["swapout_pages"],
                "swap_bytes_delta": after["swap_used_bytes"]-before["swap_used_bytes"],
                "jobs": [{k: j[k] for k in ("class", "state", "queue_ms", "run_ms",
                           "submitted_us", "started_us", "ended_us", "broker_evidence")} for j in jobs],
                "tree_footprint": {r["label"]:r["tree_footprint"] for r in records}}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    runtime = str(a.runtime.resolve(strict=True))
    if a.output.exists():
        p.error("output already exists")
    data = {"workload": "CPU mmap and sleep, GPU-tagged scheduler control only",
            "external_gpu_load_controlled": False, "trials": [], "stopped_reason": None}
    for enabled in (False, True, True, False, False, True):
        row = trial(runtime, enabled)
        data["trials"].append(row)
        if not row["clean"]:
            data["stopped_reason"] = "memory_risk"
        elif row["actual_parallel"] != (2 if enabled else 1):
            data["stopped_reason"] = "unexpected_parallelism"
        elif enabled and (row["jobs"][0]["broker_evidence"].get("tail_released_mib") != 448
                          or row["jobs"][0]["broker_evidence"].get("tail_violation")
                          or row["jobs"][1]["broker_evidence"].get("released_reservation_mib_at_start") != 448):
            data["stopped_reason"] = "unexpected_release"
        a.output.write_text(json.dumps(data, indent=2) + "\n")
        if data["stopped_reason"]:
            raise SystemExit(data["stopped_reason"])
    for enabled in (False, True):
        rows = [r for r in data["trials"] if r["release"] == enabled]
        print(enabled, "wall", statistics.median(r["makespan_ms"] for r in rows),
              "peer queue", statistics.median(r["jobs"][1]["queue_ms"] for r in rows))


if __name__ == "__main__":
    main()
