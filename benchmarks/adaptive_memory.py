#!/usr/bin/env python3
"""Exercise real CPU allocations through an isolated broker admission policy.

No GPU computation: jobs are tagged gpu solely to test the scheduler. Never
use this isolated broker to run real GPU inference alongside the live broker.
"""
import argparse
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


def trial(runtime, restart=False):
    def metrics(env):
        return json.loads(subprocess.check_output(
            [runtime, "metrics", "--samples", "1"], env=env))
    with tempfile.TemporaryDirectory(prefix="air-adapt-", dir="/tmp") as root:
        with ExitStack() as stack:
            path, env, _ = stack.enter_context(server(runtime, POLICY, root))
            before = metrics(env)
            if before["memory_pressure_raw"] != 1:
                raise RuntimeError("requires normal initial memory pressure")
            stages = []
            for i, n in enumerate((1, 1, 1, 1, 2)):
                if restart and i in (1, 2, 4):
                    stack.close()
                    path, env, _ = stack.enter_context(server(runtime, POLICY, root))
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
    args = p.parse_args()
    runtime = str(args.runtime.resolve())
    print(json.dumps({"workload": "32 MiB touched CPU allocation, scheduler-only",
                      "policy": POLICY,
                      "restart_between_stages": args.restart_between_stages,
                      "trials": [trial(runtime, args.restart_between_stages) for _ in range(args.repeats)]},
                     indent=2))


if __name__ == "__main__":
    main()
