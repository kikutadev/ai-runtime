#!/usr/bin/env python3
"""Benchmark deterministic real engine artifacts, without embedding model-specific paths.

Manifest: {"jobs":[{"id":"name","argv":["engine", "...", "{output}"],
                    "suffix":".png","arrival_ms":0}]}. Each command must create exactly one
specified output, or a set of files with explicit artifact_suffixes appended
to the output prefix, be repeatable and safe to run concurrently. The engine must
honor AI_RUNTIME_COOPERATIVE=1 for cooperative trials.
Explicit broker_serial/broker_parallel modes use the existing broker and each
job requires a label matching the workload profile. They do not bypass the
shared GPU lease. Live comparisons reject a busy start or unexpected broker
submissions and report actual overlap. External GPU users remain possible.
Optional numeric_metrics_suffix captures a bounded numeric JSON sidecar; its
volatile metrics are excluded from the deterministic artifact identity.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import signal
import statistics
import subprocess
import tempfile
import time

from broker import peak_parallel

MODES = ("serial", "parallel", "whole_lease", "cooperative")
BROKER_MODES = ("broker_serial", "broker_parallel")


def partition_hashes(path, sizes):
    """Hash exact consecutive byte ranges using at most one MiB of scratch."""
    with path.open("rb") as stream:
        hashes = []
        for size in sizes:
            if type(size) is not int or size < 0:
                raise ValueError("invalid artifact size")
            digest = hashlib.sha256()
            remaining = size
            while remaining:
                chunk = stream.read(min(remaining, 1024 * 1024))
                if not chunk:
                    raise ValueError("truncated artifact")
                digest.update(chunk)
                remaining -= len(chunk)
            hashes.append(digest.hexdigest())
        if stream.read(1):
            raise ValueError("unexpected trailing artifact bytes")
        return hashes


def file_digest(path):
    return partition_hashes(path, [path.stat().st_size])[0]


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
            command = [runtime, "run", "--record", job["label"], "--", *argv]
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
            files.append({"suffix": suffix, "bytes": size, "sha256": partition_hashes(path, [size])[0]})
        if "numeric_metrics_suffix" in job:
            metrics_path = Path(str(artifact) + job["numeric_metrics_suffix"])
            if metrics_path.stat().st_size > 16 * 1024:
                raise ValueError("numeric metrics file too large")
            metrics = json.loads(metrics_path.read_text())
            if (not isinstance(metrics, dict) or not 1 <= len(metrics) <= 64
                    or not all(re.fullmatch(r"[a-z][a-z0-9_]{0,63}", k)
                               and type(v) in (int, float) and 0 <= v <= 1e15 and math.isfinite(v)
                               for k, v in metrics.items())):
                raise ValueError("metrics must be bounded nonnegative numeric values")
            row["numeric_metrics"] = metrics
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


class LiveTrialError(RuntimeError):
    """A trial cannot be compared with the requested broker workload."""


def live_case(runtime, jobs, root, mode, timeout):
    """Collect real broker lifetimes, not just the number of submitted jobs.

    The existing broker is shared. Refuse a busy start and reject additional
    submissions observed during the trial. External GPU users remain possible.
    """
    if mode not in BROKER_MODES:
        raise ValueError("live_case requires a broker mode")
    def cli(*args):
        return json.loads(subprocess.check_output([runtime, *args], timeout=10))
    old = cli("jobs")
    if any(j["state"] not in ("succeeded", "failed", "cancelled") for j in old):
        raise LiveTrialError("broker_busy")
    policy = cli("policy") or {}
    profiles = policy.get("profiles", {})
    expected = Counter(j["label"] if j["label"] in profiles else None for j in jobs)
    before = cli("metrics", "--samples", "1")
    if (before["memory_pressure_raw"] != 1
            or before["swapout_pages"] is None or before["swap_used_bytes"] is None):
        raise LiveTrialError("memory_pressure")
    old_ids = {j["id"] for j in old}
    row = run_case(runtime, jobs, root, mode, timeout)
    after = cli("metrics", "--samples", "1")
    new = [j for j in cli("jobs") if j["id"] not in old_ids]
    same_labels = (Counter(j["label"] for j in new) == Counter(j["label"] for j in jobs)
                   if all("label" in j for j in new) else Counter(j["class"] for j in new) == expected)
    if (len(new) != len(jobs) or any(j["state"] != "succeeded" for j in new)
            or not same_labels):
        raise LiveTrialError("unexpected_broker_jobs")
    clean = (after["swapout_pages"] is not None and after["swap_used_bytes"] is not None
             and before["memory_pressure_raw"] == after["memory_pressure_raw"] == 1
             and before["swapout_pages"] == after["swapout_pages"]
             and after["swap_used_bytes"] <= before["swap_used_bytes"])
    row.update(requested_jobs=len(jobs), actual_parallel=peak_parallel(new),
               clean_endpoints=clean, metrics_before=before, metrics_after=after,
               broker_jobs=[{k: j[k] for k in ("class", "state", "queue_ms", "run_ms",
                            "started_us", "ended_us", "broker_evidence")} for j in new])
    return row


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
        if "numeric_metrics_suffix" in j:
            suffix = j["numeric_metrics_suffix"]
            if (not isinstance(suffix, str) or not re.fullmatch(r"[-._][A-Za-z0-9_.-]{0,63}", suffix)
                    or ".." in suffix or suffix in suffixes):
                raise ValueError("numeric_metrics_suffix must be safe and separate from artifacts")
    if any(m in BROKER_MODES for m in modes):
        if not all(re.fullmatch(r"[A-Za-z0-9._-]{1,96}",j.get("label","")) for j in jobs):
            raise ValueError("broker modes require an exact non-sensitive workload label for each job")
        if any(m not in BROKER_MODES for m in modes):
            raise ValueError("compare live broker modes separately from isolated direct modes")


def median_numeric_metrics(rows):
    values = {}
    for row in rows:
        for job in row["jobs"]:
            for name, value in job.get("numeric_metrics", {}).items():
                values.setdefault(job["id"], {}).setdefault(name, []).append(value)
    return {job: {name: {"count": len(samples), "median": statistics.median(samples)}
                  for name, samples in metrics.items()}
            for job, metrics in values.items()}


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
                if mode in BROKER_MODES:
                    try:
                        row = live_case(runtime,jobs,root,mode,args.timeout)
                    except LiveTrialError as e:
                        print(json.dumps({"stopped_reason":str(e),"samples":results},indent=2))
                        return 1
                else:
                    pre = metrics()
                    row = run_case(runtime,jobs,root,mode,args.timeout)
                    row["metrics_before"] = pre
                    row["metrics_after"] = metrics()
                for job in row["jobs"]:
                    hashes.setdefault(job["id"],set()).add(job["sha256"])
                results[mode].append(row)
                if mode in BROKER_MODES and any(len(values)>1 for values in hashes.values()):
                    print(json.dumps({"stopped_reason":"artifact_mismatch","samples":results},indent=2))
                    return 1
                if mode in BROKER_MODES and not row["clean_endpoints"]:
                    print(json.dumps({"stopped_reason":"memory_risk","samples":results},indent=2))
                    return 1
    exact = all(len(values)==1 for values in hashes.values())
    print(json.dumps({"repeats":args.repeats,"artifacts_exact":exact,
                      "median_makespan_ms":{m:statistics.median(r["makespan_ms"] for r in rows) for m,rows in results.items()},
                      "median_response_ms":{m:{j["id"]:statistics.median(next(x["response_ms"] for x in row["jobs"] if x["id"]==j["id"]) for row in rows) for j in jobs} for m,rows in results.items()},
                      "median_ms_including_hash":{m:statistics.median(r["wall_ms_including_hash"] for r in rows) for m,rows in results.items()},
                      "median_numeric_metrics":{m:median_numeric_metrics(rows) for m,rows in results.items()},
                      "samples":results},indent=2))
    return 0 if exact else 1


if __name__ == "__main__":
    raise SystemExit(main())
