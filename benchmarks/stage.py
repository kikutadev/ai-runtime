#!/usr/bin/env python3
"""Compare whole-process and command-buffer leases with real Metal work."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import tempfile
import time
from broker import server, rpc


def run(commands, env, parallel):
    start = time.perf_counter()
    def one(argv):
        result = subprocess.run(argv, env=env, capture_output=True, check=True, timeout=30)
        return json.loads(result.stdout)
    if parallel:
        with ThreadPoolExecutor(max_workers=len(commands)) as pool:
            rows = list(pool.map(one, commands))
    else:
        rows = [one(argv) for argv in commands]
    return (time.perf_counter()-start)*1000, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--chunks", nargs="+", type=int, choices=(1,4,16,32), default=[1,4,16,32])
    args = parser.parse_args()
    if not 3 <= args.repeats <= 20:
        parser.error("repeats must be 3..20")
    runtime = str(args.runtime.resolve(strict=True))
    probe = str(args.probe.resolve(strict=True))
    rng = random.Random(42)
    def metrics():
        return json.loads(subprocess.check_output([runtime,"metrics"], timeout=5))
    with tempfile.TemporaryDirectory(prefix="air-stage-", dir="/tmp") as temp:
        env = {**os.environ, "AI_RUNTIME_STATE_DIR": temp}
        for key in ("AI_RUNTIME_GPU_LEASE_HELD", "AI_RUNTIME_MANAGED_STAGE", "AI_RUNTIME_COOPERATIVE"):
            env.pop(key, None)  # isolated scratch locks under the outer benchmark lease
        gate = json.loads(subprocess.check_output([probe,"--gate-bench"], env=env, timeout=10))
        results = {}
        expected_checksums = None
        policy = {"admission":"memory_first","memory_budget_mib":1024,
                  "max_gpu_jobs":2,"reserve_free_mib":256,"cache_credit_pct":25,
                  "profiles":{"stage":{"solo_ms":1000,"peak_mib":512,"max_cohort_jobs":2}}}
        for chunk in args.chunks:
            base = [[probe, "32", "32", "8", str(chunk), "8000000"],
                    [probe, "64", "32", "32", str(chunk), "8000000"]]
            direct = [b+["direct"] for b in base]
            gated = [b+["cooperative"] for b in base]
            leased = [[runtime,"direct","--supervise","--",*b] for b in direct]
            with server(runtime, policy) as (path, _, _):
                def broker_stage():
                    start = time.perf_counter()
                    ids = [rpc(path, {"op":"submit","argv":argv,"cwd":os.getcwd(),
                                     "resource":"cooperative","priority":0,"class":"stage"})["id"] for argv in gated]
                    jobs = [rpc(path,{"op":"wait","id":id_}) for id_ in ids]
                    wall = (time.perf_counter()-start)*1000
                    if any(j["state"]!="succeeded" for j in jobs):
                        raise RuntimeError("broker stage job failed")
                    return wall, [{**json.loads(Path(j["stdout"]).read_text()),
                                   "broker_peak_gpu_children":j["broker_evidence"]["peak_gpu_children"],
                                   "declared_peak_mib":j["broker_evidence"]["declared_peak_mib"],
                                   "queue_ms":j["queue_ms"],
                                   "queue_reason_us":j["broker_evidence"]["queue_reason_us"]} for j in jobs]
                modes = {"serial":lambda: run(direct,env,False),
                         "parallel":lambda: run(direct,env,True),
                         "whole_lease":lambda: run(leased,env,True),
                         "stage_lease":lambda: run(gated,env,True),
                         "broker_stage":broker_stage}
                samples = {m:[] for m in modes}
                for _ in range(args.repeats):
                    order = list(modes)
                    rng.shuffle(order)
                    for mode in order:
                        pre = metrics()
                        wall, rows = modes[mode]()
                        post = metrics()
                        checksums = [r["cpu_checksum"] for r in rows]
                        if expected_checksums is None:
                            expected_checksums = checksums
                        if checksums != expected_checksums or any(r["max_abs_error"] >= .0001 for r in rows):
                            raise RuntimeError("output mismatch")
                        samples[mode].append({"wall_ms":wall, "jobs":rows,
                            "gpu_before":pre["gpu_busy_pct"],"gpu_after":post["gpu_busy_pct"],
                            "pressure_before":pre["memory_pressure_raw"],"pressure_after":post["memory_pressure_raw"],
                            "swap_before":pre["swap_used_bytes"],"swap_after":post["swap_used_bytes"],
                            "swapout_before":pre["swapout_pages"],"swapout_after":post["swapout_pages"]})
                results[str(chunk)] = {"median_ms":{k:statistics.median(x["wall_ms"] for x in v) for k,v in samples.items()}, "samples":samples}
    print(json.dumps({"workload":"dependent_metal_synthetic_not_inference","gate":gate,
                      "repeats":args.repeats,"policy":policy,"results":results},indent=2))


if __name__ == "__main__":
    main()
