#!/usr/bin/env python3
"""Compare refill admission with and without a live overrun guard.

CPU sleep commands tagged GPU solely to exercise scheduler logic. This is
not a GPU inference benchmark, and no GPU computation is performed.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time

from broker import rpc, server

THRESHOLD_MS = 500


def trial(runtime, guard):
    policy = {"admission": "memory_first", "max_gpu_jobs": 3,
              "memory_budget_mib": 512, "reserve_free_mib": 0,
              "cache_credit_pct": 25, "profiles": {
                  "long": {"solo_ms": 200, "peak_mib": 64},
                  "short": {"solo_ms": 100, "peak_mib": 64}},
              "groups": []}
    if guard:
        policy["profiles"]["long"]["parallel_overrun_ms"] = THRESHOLD_MS
    with server(runtime, policy) as (path, env, _):
        def metrics():
            return json.loads(subprocess.check_output(
                [runtime, "metrics", "--samples", "1"], env=env))
        def submit(label, seconds):
            return rpc(path, {"op": "submit", "argv": ["/bin/sh", "-c",
                        'sleep "$1"; printf ok', "sh", str(seconds)],
                        "cwd": os.getcwd(), "resource": "gpu", "priority": 0,
                        "class": label})["id"]
        before = metrics()
        if before["memory_pressure_raw"] != 1:
            raise RuntimeError("requires normal memory pressure")
        leader = submit("long", 1.4)
        peer = submit("short", .2)
        peer_done = rpc(path, {"op": "wait", "id": peer})
        assert peer_done["broker_evidence"]["peak_gpu_children"] == 2
        time.sleep(.45)
        refill = submit("short", .2)
        jobs = [rpc(path, {"op": "wait", "id": i}) for i in (leader, peer, refill)]
        assert all(j["state"] == "succeeded" and Path(j["stdout"]).read_bytes() == b"ok" for j in jobs)
        overlap = max(0, min(jobs[0]["ended_us"], jobs[2]["ended_us"]) -
                      max(jobs[0]["started_us"], jobs[2]["started_us"]))
        if guard:
            assert overlap == 0
            assert jobs[0]["broker_evidence"]["parallel_overrun"]["threshold_ms"] == THRESHOLD_MS
            assert jobs[2]["broker_evidence"]["queue_reason_us"]["parallel_overrun"] > 0
        else:
            assert overlap > 0
        after = metrics()
        return {"guard": guard, "threshold_ms": THRESHOLD_MS if guard else None,
                "refill_overlap_ms": overlap / 1000,
                "makespan_ms": (max(j["ended_us"] for j in jobs)-min(j["submitted_us"] for j in jobs))/1000,
                "metrics_before": before, "metrics_after": after,
                "jobs": [{k: j[k] for k in ("class", "state", "queue_ms", "run_ms",
                           "submitted_us", "started_us", "ended_us", "broker_evidence")} for j in jobs]}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    a = p.parse_args()
    runtime = str(a.runtime.resolve(strict=True))
    rows = [trial(runtime, guard) for guard in (False, True, True, False, False, True)]
    print(json.dumps({"workload": "CPU sleep; GPU-tagged scheduler control only",
                      "external_gpu_load_controlled": False, "trials": rows}, indent=2))


if __name__ == "__main__":
    main()
