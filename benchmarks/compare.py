#!/usr/bin/env python3
"""Compare launch overhead and complete fixed workloads; no shell interpolation."""
import argparse
import concurrent.futures
import json
import math
import os
from pathlib import Path
import random
import statistics
import subprocess
import tempfile
import time


def run_job(job, runtime, env, supervise=False, record=False, command="direct"):
    argv = job["argv"]
    if runtime:
        argv = [str(runtime), command, "--resource", job["resource"],
                *(["--supervise"] if supervise else []),
                *(["--record", "launch-probe"] if record else []), "--", *argv]
    start = time.perf_counter()
    result = subprocess.run(argv, env=env,
                            stdout=subprocess.PIPE if job.get("metal_probe") else subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, check=False)
    row = {"elapsed_ms": (time.perf_counter() - start) * 1000,
           "exit_code": result.returncode}
    if job.get("metal_probe") and result.returncode == 0:
        row["metal"] = json.loads(result.stdout)
    return row


def run_batch(jobs, mode, runtime, env):
    start = time.perf_counter()
    if mode == "serial":
        result = [run_job(job, None, env) for job in jobs]
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            futures = [pool.submit(run_job, job, runtime if mode in ("broker", "supervisor") else None, env, mode == "supervisor")
                       for job in jobs]
            result = [future.result() for future in futures]
    return {"wall_ms": (time.perf_counter() - start) * 1000, "jobs": result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--previous-runtime", type=Path, help="interleave recorded launch measurements with a previous executable")
    parser.add_argument("--previous-command", choices=("run", "direct"), default="run", help="direct execution command of the previous runtime")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--metal-probe", type=Path, help="compiled deterministic Metal benchmark executable")
    source.add_argument("--workload", type=Path, help="JSON list of {argv, resource}; commands must be repeatable and safe to run concurrently")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--launch-repeats", type=int, default=40)
    parser.add_argument("--launch-only", action="store_true", help="skip the batch workload")
    args = parser.parse_args()
    if args.repeats < 1 or args.launch_repeats < 1:
        parser.error("repeat counts must be positive")
    runtime = args.runtime.resolve(strict=True)
    previous_runtime = args.previous_runtime.resolve(strict=True) if args.previous_runtime else None
    jobs = json.loads(args.workload.read_text()) if args.workload else [
        {"argv": ["/bin/sleep", "0.2"], "resource": "gpu"},
        {"argv": ["/bin/sleep", "0.2"], "resource": "gpu"},
        {"argv": ["/bin/sleep", "0.3"], "resource": "cpu"},
    ]
    if args.metal_probe:
        probe = str(args.metal_probe.resolve(strict=True))
        jobs = [
            {"argv": [probe, "64", "64", "1"], "resource": "gpu", "metal_probe": True},
            {"argv": [probe, "64", "64", "64"], "resource": "gpu", "metal_probe": True},
        ]
    if not isinstance(jobs, list) or not jobs or any(
        not isinstance(j, dict) or j.get("resource") not in ("gpu", "cpu")
        or not isinstance(j.get("argv"), list) or not j["argv"]
        or not all(isinstance(a, str) and "\0" not in a for a in j["argv"])
        or not j["argv"][0] for j in jobs
    ):
        parser.error("invalid workload")
    if args.workload:
        jobs = [{"argv": job["argv"], "resource": job["resource"]} for job in jobs]
    rng = random.Random(0)
    with tempfile.TemporaryDirectory(prefix="ai-runtime-bench-") as state:
        env = {**os.environ, "AI_RUNTIME_STATE_DIR": state}
        subprocess.run([str(runtime), "status"], env=env, check=True, stdout=subprocess.DEVNULL)
        launch = {"direct": [], "broker": [], "supervisor": [], "recorded": []}
        if previous_runtime:
            launch["previous_recorded"] = []
        job = {"argv": ["/usr/bin/true"], "resource": "gpu"}
        for _ in range(args.launch_repeats):
            modes = list(launch)
            rng.shuffle(modes)
            for mode in modes:
                result = run_job(job, previous_runtime if mode == "previous_recorded" else (runtime if mode != "direct" else None), env,
                                 mode == "supervisor", mode in ("recorded", "previous_recorded"),
                                 args.previous_command if mode == "previous_recorded" else "direct")
                if result["exit_code"]:
                    raise RuntimeError("launch benchmark failed")
                launch[mode].append(result["elapsed_ms"])
        samples = {} if args.launch_only else {mode: [] for mode in ("serial", "parallel", "broker", "supervisor")}
        for _ in range(0 if args.launch_only else args.repeats):
            modes = list(samples)
            rng.shuffle(modes)
            for mode in modes:
                samples[mode].append(run_batch(jobs, mode, runtime, env))
    launch_medians = {mode: statistics.median(values) for mode, values in launch.items()}
    result = {"workload": "synthetic_metal" if args.metal_probe else ("custom" if args.workload else "synthetic_sleep_not_gpu"),
              "launch_repeats": args.launch_repeats, "batch_repeats": 0 if args.launch_only else args.repeats,
              "launch_median_ms": launch_medians,
              "launch_p95_ms": {mode: sorted(values)[math.ceil(len(values) * .95) - 1]
                                for mode, values in launch.items()},
              "launch_delta_ms": {mode: launch_medians[mode] - launch_medians["direct"]
                                  for mode in launch if mode != "direct"},
              "launch_samples_ms": launch,
              "batch_median_ms": {mode: statistics.median(s["wall_ms"] for s in values)
                                  for mode, values in samples.items()},
              "batch_samples": samples}
    print(json.dumps(result, indent=2))
    return int(any(j["exit_code"] != 0 for values in samples.values() for s in values for j in s["jobs"]))


if __name__ == "__main__":
    raise SystemExit(main())
