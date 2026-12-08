#!/usr/bin/env python3
"""Exercise real CPU allocations through an isolated broker admission policy.

No GPU computation: jobs are tagged gpu solely to test the scheduler. Never
use this isolated broker to run real GPU inference alongside the live broker.
"""
import argparse
import statistics
import copy
import json
from pathlib import Path
import subprocess
import tempfile
from contextlib import ExitStack

from broker import broker_batch, rpc, server

COMMAND = ["/usr/bin/python3", "-c",
           "import time; x=bytearray(32*1024*1024); "
           "x[::4096]=b'x'*8192; time.sleep(0.8); print('ok')"]
POLICY = {"admission": "memory_first", "adaptive_memory": True,
          "max_gpu_jobs": 4, "memory_budget_mib": 512,
          "reserve_free_mib": 0, "cache_credit_pct": 25,
          "profiles": {"allocation": {"solo_ms": 850, "peak_mib": 1,
                                       "max_cohort_jobs": 4}}, "groups": []}


def calibration(runtime):
    policy=copy.deepcopy(POLICY)
    policy["adaptive_memory"]=False
    policy["profiles"]["allocation"]["peak_mib"]=128
    samples={}
    with server(runtime,policy) as (path,env,_):
        for n in range(1,5):
            rows=[]
            for _ in range(3):
                wall,outputs,jobs=broker_batch(path,[COMMAND]*n,["allocation"]*n)
                if outputs != [b"ok\n"]*n or any(j["broker_evidence"]["peak_gpu_children"]!=n for j in jobs):
                    raise RuntimeError("calibration did not reach requested concurrency")
                rows.append({"wall_ms":wall,"run_wall_ms":(max(j["ended_us"] for j in jobs)-min(j["started_us"] for j in jobs))/1000})
            samples[n]=rows
    policy=copy.deepcopy(POLICY)
    policy["profiles"]["allocation"]["solo_ms"]=statistics.median(r["run_wall_ms"] for r in samples[1])
    policy["groups"]=[{"classes":["allocation"]*n,"wall_ms":statistics.median(r["run_wall_ms"] for r in samples[n])} for n in range(2,5)]
    return policy,samples


def trial(runtime, restart=False, policy=None, ramp=False):
    policy=POLICY if policy is None else policy
    def metrics(env):
        return json.loads(subprocess.check_output(
            [runtime, "metrics", "--samples", "1"], env=env))
    with tempfile.TemporaryDirectory(prefix="air-adapt-", dir="/tmp") as root:
        with ExitStack() as stack:
            path, env, _ = stack.enter_context(server(runtime, policy, root))
            before = metrics(env)
            if before["memory_pressure_raw"] != 1:
                raise RuntimeError("requires normal initial memory pressure")
            stages = []
            sequence=(1,1,1,1,2,2,2,3,3,3,4) if ramp else (1,1,1,1,2)
            restart_at=(1,2,4,5,7,8,10) if ramp else (1,2,4)
            for i, n in enumerate(sequence):
                if restart and i in restart_at:
                    stack.close()
                    path, env, _ = stack.enter_context(server(runtime, policy, root))
                prior = rpc(path, {"op": "policy"})
                wall, outputs, jobs = broker_batch(path, [COMMAND] * n, ["allocation"] * n)
                if outputs != [b"ok\n"] * n:
                    raise RuntimeError("unexpected output")
                stages.append({"wall_ms": wall, "jobs": [
                    {k: j[k] for k in ("state", "queue_ms", "run_ms",
                                       "started_us", "ended_us", "broker_evidence")}
                    for j in jobs], "prior_policy": prior,
                    "effective_policy": rpc(path, {"op": "policy"}),
                    "checkpoint_bytes": (Path(root)/"adaptive-memory.json").stat().st_size})
            after = metrics(env)
            history = json.loads(subprocess.check_output([runtime, "history"], env=env))
            return {"metrics_before": before, "metrics_after": after,
                    "stages": stages, "history": history["groups"][0]["broker_evidence"]}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    p.add_argument("--repeats", type=int, default=3, choices=range(1, 11))
    p.add_argument("--restart-between-stages", action="store_true")
    p.add_argument("--ramp-to-four",action="store_true")
    args = p.parse_args()
    runtime = str(args.runtime.resolve())
    policy,calibrated=calibration(runtime) if args.ramp_to_four else (POLICY,None)
    print(json.dumps({"workload": "32 MiB touched CPU allocation, scheduler-only",
                      "policy": policy,
                      "calibration": calibrated,
                      "restart_between_stages": args.restart_between_stages,
                      "trials": [trial(runtime, args.restart_between_stages,policy,args.ramp_to_four) for _ in range(args.repeats)]},
                     indent=2))


if __name__ == "__main__":
    main()
