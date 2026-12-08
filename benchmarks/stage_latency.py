#!/usr/bin/env python3
"""Staggered arrivals: measure short Metal job response during a long Metal job.

Run inside an exclusive host GPU lease when using the machine for other AI work.
Each trial has a separate inner lease directory. No model weights required.
"""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import random
import signal
import statistics
import subprocess
import tempfile
import time


@contextmanager
def child(argv, env):
    with subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                # Only the process group started for this trial.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.communicate()


def trial(runtime, probe, mode, chunk):
    with tempfile.TemporaryDirectory(prefix="air-latency-") as directory:
        env = dict(os.environ, AI_RUNTIME_STATE_DIR=directory)
        env.pop("AI_RUNTIME_GPU_LEASE_HELD", None)
        env.pop("AI_RUNTIME_COOPERATIVE", None)
        env.pop("AIR_PROBE_READY_FILE", None)
        ready = Path(directory) / "ready"
        long = [probe, "64", "96", "32", str(chunk), "8000000"]
        short = [probe, "16", "4", "8", "4", "1000000"]
        if mode == "stage":
            long += ["cooperative"]
            short += ["cooperative"]
        else:
            long += ["direct"]
            short += ["direct"]
            if mode == "whole":
                long = [runtime, "run", "--supervise", "--", *long]
                short = [runtime, "run", "--supervise", "--", *short]
        start = time.monotonic()
        with child(long, dict(env, AIR_PROBE_READY_FILE=str(ready))) as p:
            deadline = start + 20
            while not ready.exists():
                if p.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("long probe did not publish GPU readiness")
                time.sleep(.001)
            arrival = time.monotonic()
            if p.poll() is not None:
                raise RuntimeError("long probe completed before short arrival")
            with child(short, env) as q:
                short_out, short_err = q.communicate(timeout=30)
                if q.returncode:
                    raise RuntimeError(short_err.decode(errors="replace"))
            short_end = time.monotonic()
            long_alive_at_short_completion = p.poll() is None
            out, err = p.communicate(timeout=30)
            if p.returncode:
                raise RuntimeError(err.decode(errors="replace"))
            end = time.monotonic()
        rows = [json.loads(out), json.loads(short_out)]
        if any(r["max_abs_error"] >= .0001 for r in rows):
            raise RuntimeError("GPU output mismatch")
        return {"short_response_ms": (short_end-arrival)*1000,
                "pair_wall_ms": (end-start)*1000,
                "short_arrival_ms": (arrival-start)*1000,
                "long_alive_at_short_completion": long_alive_at_short_completion,
                "long": rows[0], "short": rows[1]}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    p.add_argument("--probe", type=Path, required=True)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--chunks", type=int, nargs="+", default=[1, 4, 16, 32])
    a = p.parse_args()
    if not 1 <= a.repeats <= 30 or any(not 1 <= n <= 96 for n in a.chunks):
        p.error("repeats 1..30; chunks 1..96")
    runtime, probe = (str(x.resolve(strict=True)) for x in (a.runtime, a.probe))
    rng = random.Random(42)
    result = {}
    checksum = None
    for chunk in a.chunks:
        samples = {m: [] for m in ("direct", "whole", "stage")}
        for _ in range(a.repeats):
            modes = list(samples)
            rng.shuffle(modes)
            for mode in modes:
                before = json.loads(subprocess.check_output([runtime, "metrics"], timeout=5))
                row = trial(runtime, probe, mode, chunk)
                after = json.loads(subprocess.check_output([runtime, "metrics"], timeout=5))
                row["host_before"] = before
                row["host_after"] = after
                actual = [row[k]["cpu_checksum"] for k in ("long", "short")]
                if checksum is None:
                    checksum = actual
                if actual != checksum:
                    raise RuntimeError("CPU work mismatch")
                samples[mode].append(row)
        result[str(chunk)] = {
            "median": {m: {k: statistics.median(r[k] for r in rs)
                           for k in ("short_response_ms", "pair_wall_ms")}
                       for m, rs in samples.items()},
            "samples": samples,
        }
    print(json.dumps({"workload": "staggered_synthetic_metal_not_inference",
                      "repeats": a.repeats, "results": result}, indent=2))


if __name__ == "__main__":
    main()
