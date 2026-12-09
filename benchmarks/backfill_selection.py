#!/usr/bin/env python3
"""Compare candidate selection, using CPU-only jobs tagged GPU."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time

from broker import server, rpc, peak_parallel

LEADER = """import os, pathlib, sys, time
marker = pathlib.Path(sys.argv[1])
while not marker.exists():
    time.sleep(.01)
pathlib.Path(os.environ["AI_RUNTIME_MEMORY_TAIL_SIGNAL"]).touch(mode=0o600, exist_ok=False)
time.sleep(1.6)
print("leader")
"""


def trial(runtime, name):
    policy = {"admission": "memory_first", "queue_order": "shortest",
              "max_gpu_jobs": 2, "memory_budget_mib": 512,
              "reserve_free_mib": 0, "cache_credit_pct": 25, "backfill_max_jobs": 1,
              "profiles": {
                  "leader": {"solo_ms": 4000, "peak_mib": 512, "tail_peak_mib": 64},
                  "head": {"solo_ms": 20, "peak_mib": 512},
                  "medium": {"solo_ms": 700, "peak_mib": 128},
                  "short": {"solo_ms": 100, "peak_mib": 128}}, "groups": []}
    with server(runtime, policy) as (path, env, _):
        def metrics():
            return json.loads(subprocess.check_output(
                [runtime, "metrics", "--samples", "1"], env=env))
        before = metrics()
        if before["memory_pressure_raw"] != 1:
            raise RuntimeError("normal pressure required")
        def submit(label, argv):
            return rpc(path, {"op": "submit", "argv": argv, "cwd": os.getcwd(),
                              "resource": "gpu", "priority": 0, "class": label})["id"]
        marker = Path(env["AI_RUNTIME_STATE_DIR"]) / "release"
        leader = submit("leader", [sys.executable, "-c", LEADER, str(marker)])
        ids = [leader]
        try:
            for label, duration in (("head", ".1"), ("medium", ".7"), ("short", ".1")):
                ids.append(submit(label, ["/bin/sh", "-c", "sleep "+duration+"; printf "+label]))
            for i in ids[1:]:
                assert rpc(path, {"op": "job", "id": i})["state"] == "queued"
        finally:
            marker.touch()
        jobs = [rpc(path, {"op": "wait", "id": i}) for i in ids]
        assert all(j["state"] == "succeeded" for j in jobs)
        assert [Path(j["stdout"]).read_bytes() for j in jobs] == [b"leader\n", b"head", b"medium", b"short"]
        assert peak_parallel(jobs) == 2
        selected = [j["class"] for j in jobs if j["broker_evidence"].get("backfilled")]
        assert selected == (["medium"] if name == "before" else ["short"])
        assert jobs[1]["broker_evidence"]["bypassed_by_jobs"] == 1
        assert jobs[1]["started_us"] >= jobs[0]["ended_us"]
        after = metrics()
        records = [json.loads(f.read_text()) for f in Path(env["AI_RUNTIME_STATE_DIR"], "history").glob("*.json")]
        assert len(records) == 4
        clean = (before["memory_pressure_raw"] == after["memory_pressure_raw"] == 1
                 and before["swapout_pages"] == after["swapout_pages"]
                 and after["swap_used_bytes"] <= before["swap_used_bytes"]
                 and all(r["during_run"]["max_pressure_raw"] == 1 and
                         r["during_run"]["first_swapout_pages"] == r["during_run"]["max_swapout_pages"]
                         for r in records))
        return {"version":name,"clean":clean,"selected":selected[0],"actual_parallel":2,
                "makespan_ms":(max(j["ended_us"] for j in jobs)-min(j["submitted_us"] for j in jobs))/1000,
                "swapout_delta":after["swapout_pages"]-before["swapout_pages"],
                "swap_bytes_delta":after["swap_used_bytes"]-before["swap_used_bytes"],
                "jobs":[{**{k:j[k] for k in ("class","queue_ms","run_ms","state","broker_evidence")},
                         "response_ms":(j["ended_us"]-j["submitted_us"])/1000} for j in jobs]}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for key in ("before","after","output"):
        p.add_argument("--"+key, type=Path, required=True)
    a=p.parse_args()
    if a.output.exists():
        p.error("output already exists")
    data={"workload":"CPU sleep with GPU tags, isolated broker; no GPU computation",
          "external_gpu_load_controlled":False,"trials":[],"stopped_reason":None}
    for name in ("before","after","after","before","before","after"):
        row=trial(str(getattr(a,name).resolve(strict=True)),name)
        data["trials"].append(row)
        if not row["clean"]:
            data["stopped_reason"]="memory_risk"
        a.output.write_text(json.dumps(data,indent=2)+"\n")
        if data["stopped_reason"]:
            raise SystemExit(data["stopped_reason"])
    data["summary"]={}
    for name in ("before","after"):
        rows=[r for r in data["trials"] if r["version"]==name]
        data["summary"][name]={"median_makespan_ms":statistics.median(r["makespan_ms"] for r in rows),
          "median_response_ms":{label:statistics.median(j["response_ms"] for r in rows for j in r["jobs"] if j["class"]==label)
                                 for label in ("leader","head","medium","short")}}
    a.output.write_text(json.dumps(data,indent=2)+"\n")
    print(json.dumps(data["summary"]))


if __name__ == "__main__":
    main()
