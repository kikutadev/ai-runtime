#!/usr/bin/env python3
"""Benchmark deterministic real engine artifacts, without embedding model-specific paths.

Manifest: {"jobs":[{"id":"name","argv":["engine", "...", "{output}"],
                    "suffix":".png"}]}. Each command must create exactly one
specified output, be repeatable and safe to run concurrently. The engine must
honor AI_RUNTIME_COOPERATIVE=1 for cooperative trials.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import random
import re
import signal
import statistics
import subprocess
import tempfile
import time

MODES = ("serial", "parallel", "whole_lease", "cooperative")


def timed(argv, env, timeout):
    start = time.perf_counter()
    with subprocess.Popen(argv, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.PIPE, start_new_session=True) as proc:
        try:
            _, stderr = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.communicate()
            raise
    if proc.returncode:
        raise RuntimeError(f"engine exited {proc.returncode}")
    def metric(label):
        match = re.search(rb"(?m)^\s*(\d+)\s+" + label + rb"\s*$", stderr)
        return int(match.group(1)) if match else None
    return {"wall_ms": (time.perf_counter()-start)*1000,
            "peak_rss_bytes": metric(b"maximum resident set size"),
            "peak_footprint_bytes": metric(b"peak memory footprint")}


def run_case(runtime, jobs, root, mode, timeout):
    env = {**os.environ, "AI_RUNTIME_STATE_DIR": str(root / "state"),
           "AI_RUNTIME_COOPERATIVE": "0"}
    env.pop("AI_RUNTIME_GPU_LEASE_HELD", None)
    def one(job):
        artifact = root / (job["id"] + job["suffix"])
        argv = [arg.replace("{output}", str(artifact)) for arg in job["argv"]]
        command = ["/usr/bin/time", "-l", *argv]
        if mode == "whole_lease":
            command = [runtime, "run", "--", *command]
        elif mode == "cooperative":
            command = [runtime, "run", "--resource", "cooperative", "--", *command]
        row = timed(command, env, timeout)
        row["id"] = job["id"]
        row["artifact_bytes"] = artifact.stat().st_size
        if row["artifact_bytes"] == 0:
            raise RuntimeError("empty artifact")
        with artifact.open("rb") as stream:
            row["sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        return row
    start = time.perf_counter()
    if mode == "serial":
        rows = [one(job) for job in jobs]
    else:
        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            rows = list(pool.map(one, jobs))
    return {"wall_ms_including_hash": (time.perf_counter()-start)*1000, "jobs": rows}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", required=True, type=Path)
    p.add_argument("--manifest", required=True, type=Path)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--timeout", type=int, default=600)
    p.add_argument("--modes", nargs="+", choices=MODES, default=list(MODES))
    args = p.parse_args()
    if not 1 <= args.repeats <= 30 or not 1 <= args.timeout <= 3600:
        p.error("repeats must be 1..30; timeout 1..3600")
    runtime = str(args.runtime.resolve(strict=True))
    jobs = json.loads(args.manifest.read_text())["jobs"]
    if not isinstance(jobs,list) or not 1 <= len(jobs) <= 8:
        p.error("require 1..8 jobs")
    ids = set()
    for j in jobs:
        if not isinstance(j,dict) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",j.get("id","")) or j["id"] in ids:
            p.error("invalid or duplicate job id")
        ids.add(j["id"])
        if not re.fullmatch(r"\.[A-Za-z0-9]{1,12}",j.get("suffix","")) or not isinstance(j.get("argv"),list) or not j["argv"] or not all(isinstance(a,str) and "\0" not in a for a in j["argv"]) or sum(a.count("{output}") for a in j["argv"]) != 1:
            p.error("invalid argv, suffix, or output placeholder")
    modes = list(dict.fromkeys(args.modes))
    results = {mode: [] for mode in modes}
    rng = random.Random(17)
    def metrics():
        return json.loads(subprocess.check_output([runtime, "metrics"], timeout=5))
    hashes = {}
    for _ in range(args.repeats):
        order = modes[:]
        rng.shuffle(order)
        for mode in order:
            with tempfile.TemporaryDirectory(prefix="air-engine-",dir="/tmp") as temp:
                root = Path(temp)
                pre = metrics()
                row = run_case(runtime,jobs,root,mode,args.timeout)
                post = metrics()
                row["metrics_before"] = pre
                row["metrics_after"] = post
                for job in row["jobs"]:
                    hashes.setdefault(job["id"],set()).add(job["sha256"])
                results[mode].append(row)
    exact = all(len(values)==1 for values in hashes.values())
    print(json.dumps({"repeats":args.repeats,"artifacts_exact":exact,
                      "median_ms_including_hash":{m:statistics.median(r["wall_ms_including_hash"] for r in rows) for m,rows in results.items()},
                      "samples":results},indent=2))
    return 0 if exact else 1


if __name__ == "__main__":
    raise SystemExit(main())
