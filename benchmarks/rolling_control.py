#!/usr/bin/env python3
"""Measure barrier overhead with synthetic long and short sleep jobs."""
import argparse
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    if not 1 <= args.repeats <= 30:
        parser.error("repeats must be 1..30")
    runtime = str(args.runtime.resolve(strict=True))
    jobs = [("long", ".4"), ("short", ".12"), ("long", ".4"),
            ("short", ".12"), ("short", ".12"), ("short", ".12")]
    manifest = {
        "memory_budget_mib": 200,
        "profiles": {"long": {"solo_ms": 400, "peak_mib": 100},
                     "short": {"solo_ms": 120, "peak_mib": 100}},
        "groups": [{"classes": ["long", "short"], "wall_ms": 400}],
        "jobs": [{"id": str(i), "class": kind, "argv": ["/bin/sleep", seconds]}
                 for i, (kind, seconds) in enumerate(jobs)]
    }
    times = {"wave": [], "rolling": []}
    rng = random.Random(7)
    with tempfile.TemporaryDirectory(prefix="ai-runtime-control-") as temp:
        path = Path(temp) / "manifest.json"
        path.write_text(json.dumps(manifest))
        env = {**os.environ, "AI_RUNTIME_STATE_DIR": temp}
        plan = json.loads(subprocess.check_output([runtime, "plan", str(path)], env=env, timeout=5))
        for _ in range(args.repeats):
            order = list(times)
            rng.shuffle(order)
            for mode in order:
                pressure = json.loads(subprocess.check_output([runtime, "metrics"], timeout=5))["memory_pressure_raw"]
                if pressure != 1:
                    raise RuntimeError("control requires normal memory pressure")
                start = time.perf_counter()
                subprocess.run([runtime, "batch", *(["--rolling"] if mode == "rolling" else []),
                                str(path)], env=env, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL, check=True, timeout=10)
                times[mode].append((time.perf_counter() - start) * 1000)
    print(json.dumps({"workload": "synthetic_sleep_not_gpu", "plan": plan,
                      "median_ms": {k: statistics.median(v) for k, v in times.items()},
                      "samples_ms": times}, indent=2))


if __name__ == "__main__":
    main()
