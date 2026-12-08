#!/usr/bin/env python3
"""Benchmark deterministic real engine artifacts, without embedding model-specific paths.

Manifest: {"jobs":[{"id":"name","argv":["engine", "...", "{output}"],
                    "suffix":".png","arrival_ms":0}]}. Each command must create exactly one
specified output, or a set of files with explicit artifact_suffixes appended
to the output prefix, be repeatable and safe to run concurrently. The engine must
honor AI_RUNTIME_COOPERATIVE=1 for cooperative trials.
Explicit broker_serial/broker_parallel modes use the existing broker and each
job requires a label matching the workload profile. They do not bypass the
shared GPU lease. Other broker clients can affect the measured times.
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
BROKER_MODES = ("broker_serial", "broker_parallel")


def timed(argv, env, timeout, broker=False):
    start = time.perf_counter()
    with subprocess.Popen(argv, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.PIPE, start_new_session=True) as proc:
        try:
            _, stderr = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            if broker:
                # Give the synchronous client time to cancel its own job.
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.communicate()
            else:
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
    broker = mode in BROKER_MODES
    env = {**os.environ, "AI_RUNTIME_COOPERATIVE": "0"}
    if not broker:
        env["AI_RUNTIME_STATE_DIR"] = str(root / "state")
    env.pop("AI_RUNTIME_GPU_LEASE_HELD", None)
    start = time.perf_counter()
    def one(job):
        arrival = start + job.get("arrival_ms", 0) / 1000
        time.sleep(max(0, arrival - time.perf_counter()))
        launched = time.perf_counter()
        artifact = root / (job["id"] + job["suffix"])
        argv = [arg.replace("{output}", str(artifact)) for arg in job["argv"]]
        command = ["/usr/bin/time", "-l", *argv]
        if mode == "whole_lease":
            command = [runtime, "direct", "--", *command]
        elif mode == "cooperative":
            command = [runtime, "direct", "--resource", "cooperative", "--", *command]
        elif broker:
            command = [runtime, "run", "--record", job["label"], "--", *command]
        row = timed(command, env, timeout, broker=broker)
        finished = time.perf_counter()
        row["id"] = job["id"]
        row["arrival_ms"] = job.get("arrival_ms", 0)
        row["launch_ms"] = (launched - start) * 1000
        row["response_ms"] = (finished - arrival) * 1000
        row["completed_ms"] = (finished - start) * 1000
        return row
    if mode in ("serial", "broker_serial"):
        rows = [one(job) for job in sorted(jobs, key=lambda j: j.get("arrival_ms", 0))]
    else:
        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            rows = list(pool.map(one, jobs))
    by_id = {job["id"]: job for job in jobs}
    for row in rows:
        job = by_id[row["id"]]
        artifact = root / (job["id"] + job["suffix"])
        suffixes = job.get("artifact_suffixes", [""])
        files = []
        for suffix in suffixes:
            path = Path(str(artifact) + suffix)
            size = path.stat().st_size
            if size == 0:
                raise RuntimeError("empty artifact")
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            files.append({"suffix": suffix, "bytes": size, "sha256": digest.hexdigest()})
        row["artifact_bytes"] = sum(f["bytes"] for f in files)
        if "artifact_suffixes" in job:
            row["artifacts"] = files
            # Hash the ordered manifest, not just concatenated bytes, so
            # boundaries and artifact names are part of the identity.
            row["sha256"] = hashlib.sha256(json.dumps(files, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        else:
            row["sha256"] = files[0]["sha256"]
    return {"wall_ms_including_hash": (time.perf_counter()-start)*1000,
            "makespan_ms": max(row["completed_ms"] for row in rows), "jobs": rows}


def validate_jobs(jobs, modes):
    if not isinstance(jobs,list) or not 1 <= len(jobs) <= 8:
        raise ValueError("require 1..8 jobs")
    ids = set()
    for j in jobs:
        if not isinstance(j,dict) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",j.get("id","")) or j["id"] in ids:
            raise ValueError("invalid or duplicate job id")
        ids.add(j["id"])
        delay = j.get("arrival_ms", 0)
        if type(delay) is not int or not 0 <= delay <= 600000:
            raise ValueError("arrival_ms must be an integer in 0..600000")
        if not re.fullmatch(r"\.[A-Za-z0-9]{1,12}",j.get("suffix","")) or not isinstance(j.get("argv"),list) or not j["argv"] or not all(isinstance(a,str) and "\0" not in a for a in j["argv"]) or sum(a.count("{output}") for a in j["argv"]) != 1:
            raise ValueError("invalid argv, suffix, or output placeholder")
        suffixes = j.get("artifact_suffixes", [""])
        if "artifact_suffixes" in j and (not isinstance(suffixes,list) or not 1 <= len(suffixes) <= 32
                or not all(isinstance(s,str) and re.fullmatch(r"[-._][A-Za-z0-9_.-]{0,63}",s) and ".." not in s for s in suffixes)
                or len(set(suffixes)) != len(suffixes)):
            raise ValueError("artifact_suffixes requires 1..32 unique safe suffixes")
    if any(m in BROKER_MODES for m in modes):
        if not all(re.fullmatch(r"[A-Za-z0-9._-]{1,96}",j.get("label","")) for j in jobs):
            raise ValueError("broker modes require an exact non-sensitive workload label for each job")
        if any(m not in BROKER_MODES for m in modes):
            raise ValueError("compare live broker modes separately from isolated direct modes")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", required=True, type=Path)
    p.add_argument("--manifest", required=True, type=Path)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--timeout", type=int, default=600)
    p.add_argument("--modes", nargs="+", choices=MODES + BROKER_MODES, default=list(MODES))
    args = p.parse_args()
    if not 1 <= args.repeats <= 30 or not 1 <= args.timeout <= 3600:
        p.error("repeats must be 1..30; timeout 1..3600")
    runtime = str(args.runtime.resolve(strict=True))
    jobs = json.loads(args.manifest.read_text())["jobs"]
    modes = list(dict.fromkeys(args.modes))
    try:
        validate_jobs(jobs,modes)
    except ValueError as e:
        p.error(str(e))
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
                      "median_makespan_ms":{m:statistics.median(r["makespan_ms"] for r in rows) for m,rows in results.items()},
                      "median_response_ms":{m:{j["id"]:statistics.median(next(x["response_ms"] for x in row["jobs"] if x["id"]==j["id"]) for row in rows) for j in jobs} for m,rows in results.items()},
                      "median_ms_including_hash":{m:statistics.median(r["wall_ms_including_hash"] for r in rows) for m,rows in results.items()},
                      "samples":results},indent=2))
    return 0 if exact else 1


if __name__ == "__main__":
    raise SystemExit(main())
