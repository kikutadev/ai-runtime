#!/usr/bin/env python3
"""Calibrate grouped Metal workloads and test the plan on a fresh batch.

Synthetic kernels, not AI inference. The policy uses whole-process wall times
rather than assuming that GPU timestamp intervals are exclusive.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from itertools import combinations_with_replacement
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import tempfile
import time


def direct(commands):
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=len(commands)) as pool:
        results = list(pool.map(lambda argv: subprocess.run(
            argv, capture_output=True, check=True, timeout=60), commands))
    wall_ms = (time.perf_counter() - start) * 1000
    return {"wall_ms": wall_ms, "outputs": [json.loads(r.stdout) for r in results]}


def waves(groups):
    start = time.perf_counter()
    outputs = []
    for group in groups:
        outputs.extend(direct(group)["outputs"])
    return {"wall_ms": (time.perf_counter() - start) * 1000, "outputs": outputs}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    p.add_argument("--probe", type=Path, required=True)
    p.add_argument("--repeats", type=int, default=5)
    args = p.parse_args()
    if not 3 <= args.repeats <= 30:
        p.error("repeats must be 3..30")
    runtime = str(args.runtime.resolve(strict=True))
    probe = str(args.probe.resolve(strict=True))
    # Different kernel loads; memory figures are conservative user-supplied
    # estimates, not measurements of actual peak system memory.
    classes = {"light": (16, 16, 4), "low_fma": (128, 96, 1), "high_fma": (64, 96, 128)}
    cmds = {name: [probe, *map(str, settings)] for name, settings in classes.items()}
    cases = [(name,) for name in classes] + list(combinations_with_replacement(classes, 2)) + list(combinations_with_replacement(classes, 3))
    samples = {case: [] for case in cases}
    rng = random.Random(42)
    def metrics():
        return json.loads(subprocess.check_output([runtime, "metrics"], timeout=5))
    before = metrics()
    for name in classes:
        direct([cmds[name]]) # warm pipeline and executable caches
    for _ in range(args.repeats):
        order = cases[:]
        rng.shuffle(order)
        for case in order:
            pre = metrics()
            row = direct([cmds[name] for name in case])
            row["metrics_before"] = pre
            row["metrics_after"] = metrics()
            samples[case].append(row)
    median = lambda case: statistics.median(x["wall_ms"] for x in samples[case])
    profiles = {name: {"solo_ms": median((name,)), "peak_mib": 2 * settings[0] + 128}
                for name, settings in classes.items()}
    groups = [{"classes": list(case), "wall_ms": median(case)}
             for case in cases if len(case) >= 2]
    # Held-out batch: different order, three classes and repeated jobs.
    sequence = ["low_fma", "high_fma", "low_fma", "light", "high_fma", "light"]
    jobs = [{"id": str(i), "class": name, "argv": cmds[name]} for i, name in enumerate(sequence)]
    manifest = {"memory_budget_mib": 1024, "profiles": profiles, "groups": groups, "jobs": jobs}
    commands = [j["argv"] for j in jobs]
    with tempfile.TemporaryDirectory(prefix="ai-runtime-matrix-") as temp:
        path = Path(temp) / "manifest.json"
        path.write_text(json.dumps(manifest))
        env = {**os.environ, "AI_RUNTIME_STATE_DIR": temp}
        plan = json.loads(subprocess.check_output([runtime, "plan", str(path)], env=env, timeout=5))
        pair_path = Path(temp) / "pairs.json"
        pair_path.write_text(json.dumps({**manifest, "groups": [g for g in groups if len(g["classes"]) == 2]}))
        def planned(manifest_path=path, rolling=False):
            start = time.perf_counter()
            result = subprocess.run([runtime, "batch", *(["--rolling"] if rolling else []), str(manifest_path)], env=env,
                                    capture_output=True, check=True, timeout=60)
            return {"wall_ms": (time.perf_counter() - start) * 1000,
                    "outputs": [json.loads(line) for line in result.stdout.splitlines()]}
        modes = {"serial": lambda: waves([[c] for c in commands]),
                 "parallel_all": lambda: direct(commands),
                 "fixed_pairs": lambda: waves([commands[i:i+2] for i in range(0,len(commands),2)]),
                 "fixed_triples": lambda: waves([commands[i:i+3] for i in range(0,len(commands),3)]),
                 "planned_pairs": lambda: planned(pair_path),
                 "planned": planned,
                 "rolling": lambda: planned(rolling=True)}
        held = {mode: [] for mode in modes}
        for _ in range(args.repeats):
            order = list(modes)
            rng.shuffle(order)
            for mode in order:
                pre = metrics()
                row = modes[mode]()
                row["metrics_before"] = pre
                row["metrics_after"] = metrics()
                if len(row["outputs"]) != len(commands):
                    raise RuntimeError("missing validated outputs")
                held[mode].append(row)
    after = metrics()
    result = {
        "workload": "synthetic_metal_not_model_inference",
        "repeats": args.repeats,
        "classes": classes,
        "profiles": profiles,
        "groups": [{**group, "speedup_vs_serial": sum(profiles[c]["solo_ms"] for c in group["classes"])/group["wall_ms"]} for group in groups],
        "plan": plan, "held_out_sequence": sequence,
        "held_out_median_ms": {mode: statistics.median(row["wall_ms"] for row in rows)
                               for mode, rows in held.items()},
        "calibration_samples": [{"classes": list(case), "samples": rows} for case, rows in samples.items()],
        "held_out_samples": held,
        "metrics_before": before, "metrics_after": after,
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
