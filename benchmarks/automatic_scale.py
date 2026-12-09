#!/usr/bin/env python3
"""Registration-free scaling under continuous demand (CPU control, GPU tags)."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from broker import rpc, server, peak_parallel

POLICY = {"admission": "memory_first", "adaptive_memory": True,
          "max_gpu_jobs": 4, "memory_budget_mib": 1024,
          "reserve_free_mib": 0, "cache_credit_pct": 25}
LABEL = "auto-backlog-control"


def run(runtime, name, count):
    with tempfile.TemporaryDirectory(prefix="air-auto-scale-", dir="/tmp") as root:
        with server(runtime, POLICY, root) as (path, env, _):
            def metrics():
                m = json.loads(subprocess.check_output(
                    [runtime, "metrics", "--samples", "1"], env=env))
                return {k: v for k, v in m.items() if not k.startswith("gpu_last_submission")}
            def submit(duration):
                return rpc(path, {"op": "submit", "argv": ["/bin/sh", "-c",
                    "sleep "+duration+"; printf ok"], "cwd": os.getcwd(),
                    "resource": "gpu", "priority": 0, "record": LABEL})["id"]
            def wait(i):
                row = rpc(path, {"op": "wait", "id": i})
                if row["state"] != "succeeded" or Path(row["stdout"]).read_bytes() != b"ok":
                    raise RuntimeError("unexpected result")
                return row
            pre = metrics()
            if pre["memory_pressure_raw"] != 1:
                return {"version": name, "stopped_reason": "memory_pressure", "metrics_before": pre}
            solos = [wait(submit("1.2")) for _ in range(2)]
            policy = rpc(path, {"op": "policy"})
            key = solos[0]["broker_evidence"]["automatic_key"]
            if not key or key not in policy["profiles"]:
                return {"version": name, "stopped_reason": "insufficient_observation",
                        "metrics_before": pre, "policy": policy}
            initial = policy["profiles"][key]["max_cohort_jobs"]
            ids = [submit("1.0" if i % 2 == 0 else "1.2") for i in range(count)]
            jobs = [wait(i) for i in ids]
            post = metrics()
            policy = rpc(path, {"op": "policy"})
            records = [json.loads(p.read_text()) for p in Path(root, "history").glob("*.json")]
            clean = (pre["memory_pressure_raw"] == post["memory_pressure_raw"] == 1
                     and pre["swapout_pages"] == post["swapout_pages"]
                     and pre["swap_used_bytes"] >= post["swap_used_bytes"]
                     and all(r["during_run"]["max_pressure_raw"] == 1 and
                         r["during_run"]["first_swapout_pages"] == r["during_run"]["max_swapout_pages"]
                         for r in records))
            result = {"version": name, "stopped_reason": None if clean else "memory_risk",
                      "calibration_jobs": 2, "backlog_jobs": count, "outputs_exact": True,
                      "actual_parallel": peak_parallel(jobs),
                      "wall_ms": (max(j["ended_us"] for j in jobs)-min(j["submitted_us"] for j in jobs))/1000,
                      "initial_limit": initial, "final_limit": policy["profiles"][key]["max_cohort_jobs"],
                      "scale_events": [j["broker_evidence"]["automatic_scale"] for j in jobs
                                       if j["broker_evidence"].get("automatic_scale")],
                      "probe_wait_us": sum(j["broker_evidence"]["queue_reason_us"].get("adaptive_probe_boundary",0) for j in jobs),
                      "metrics_before": pre, "metrics_after": post,
                      "jobs": [{k: j[k] for k in ("state","class","queue_ms","run_ms","started_us","ended_us","broker_evidence")} for j in jobs]}
        with server(runtime, POLICY, root) as (path, _, _):
            after_restart = rpc(path, {"op": "policy"})
            result["restored_limit"] = after_restart["profiles"][key]["max_cohort_jobs"]
            assert result["restored_limit"] == result["final_limit"]
        return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--before", required=True, type=Path)
    p.add_argument("--after", required=True, type=Path)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--jobs", type=int, default=24, choices=range(12, 65))
    a = p.parse_args()
    if a.output.exists():
        p.error("output already exists")
    data = {"workload": "CPU sleep control, GPU scheduler tags only",
            "external_gpu_load_controlled": False, "policy": POLICY, "trials": []}
    for name in ("before", "after"):
        row = run(str(getattr(a,name).resolve(strict=True)), name, a.jobs)
        data["trials"].append(row)
        a.output.write_text(json.dumps(data,indent=2)+"\n")
        print({k:row.get(k) for k in ("version","stopped_reason","actual_parallel","wall_ms","initial_limit","final_limit","restored_limit","probe_wait_us")},flush=True)
        if row["stopped_reason"]:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
