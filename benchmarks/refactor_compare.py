#!/usr/bin/env python3
"""Compare two broker binaries under the same outer ai-run GPU lease."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile

from broker import broker_batch, peak_parallel, server, metrics, clean
from engine import file_digest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "engine", "model", "output"):
        p.add_argument("--" + name, type=Path, required=True)
    p.add_argument("--repeats", type=int, choices=range(1, 9), default=3)
    p.add_argument("--discovery", action="store_true",
                   help="Compare three queued requests with no pre-registered profile")
    p.add_argument("--host-ceiling", action="store_true",
                   help="Compare the fixed 6912 MiB ceiling with host-derived admission")
    a = p.parse_args()
    if os.environ.get("AI_RUNTIME_GPU_LEASE_HELD") != "1":
        p.error("run under the shared GPU lease: ai-run LABEL -- python3 ...")
    if a.output.exists():
        p.error("output exists")
    binaries = {k: getattr(a, k).resolve(strict=True) for k in ("baseline", "candidate")}
    engine = a.engine.resolve(strict=True)
    model = a.model.resolve(strict=True)
    os.environ.update(P_IMAGE_TEXT_PREFETCH="1", P_IMAGE_TEXT_PIPELINE="0",
                      P_IMAGE_COMMAND_TIMING="1")
    policy = {"admission": "memory_first", "adaptive_memory": True,
              "max_gpu_jobs": 2, "memory_budget_mib": 2048,
              "reserve_free_mib": 1024, "cache_credit_pct": 25,
              "live_reservation_credit_pct": 25,
              "profiles": {"text": {"solo_ms": 1500, "peak_mib": 1024}}}
    policies = {mode: dict(policy) for mode in binaries}
    if a.discovery and a.host_ceiling:
        p.error("select one comparison")
    if a.discovery:
        for policy in policies.values():
            policy.pop("profiles")
    if a.host_ceiling:
        policies["baseline"].update(memory_budget_mib=6912, live_reservation_credit_pct=0)
        policies["candidate"].pop("memory_budget_mib")
        policies["candidate"].pop("live_reservation_credit_pct")
    prompts = ("A blue ceramic cup", "A red fox in a forest")
    if a.discovery:
        prompts += ("A green glass bottle",)
    data = {"workload": "P-Image text conditioning, fixed independent prompts",
            "discovery": a.discovery, "requests_per_trial": len(prompts),
            "runtime_sha256": {k: file_digest(v) for k, v in binaries.items()},
            "engine_sha256": file_digest(engine), "policies": policies,
            "external_gpu_load_controlled": False, "trials": [], "stopped_reason": None}
    def save():
        a.output.write_text(json.dumps(data, indent=2) + "\n")
    reference = None
    for i in range(a.repeats):
        for mode in (("baseline", "candidate") if i % 2 == 0 else ("candidate", "baseline")):
            try:
                runtime = binaries[mode]
                pre = metrics(runtime)
                mib = 1048576
                headroom = (pre["memory_free_bytes"] + min(pre["memory_file_backed_bytes"],
                            pre["memory_inactive_bytes"]) // 4) // mib
                if pre["memory_pressure_raw"] != 1 or headroom < 3072:
                    raise RuntimeError("insufficient_headroom")
                with tempfile.TemporaryDirectory(prefix="air-refactor-") as temp:
                    outputs = [Path(temp) / f"{j}.f32" for j in range(len(prompts))]
                    commands = [[str(engine), "condition", str(model), prompt, str(out)]
                                for prompt, out in zip(prompts, outputs)]
                    with server(str(runtime), policies[mode]) as (sock, _, _):
                        wall, _, jobs = broker_batch(
                            sock, commands, None if a.discovery else ["text"] * len(prompts),
                            record="text-discovery" if a.discovery else None)
                        records = [json.loads(f.read_text()) for f in
                                   (sock.parent / "history").glob("*.json")]
                        if len(records) != len(prompts):
                            raise RuntimeError("missing_history")
                    hashes = [file_digest(f) for f in outputs]
                post = metrics(runtime)
                peaks = [max(r["tree_footprint"].get("peak_sampled_sum_bytes") or 0,
                             r["tree_footprint"].get("largest_observed_lifetime_peak_bytes") or 0)
                         for r in records]
                allocations = [r["broker_evidence"]["engine_allocation"]["peak_allocated_bytes"]
                               for r in records]
                row = {"version": mode, "repeat": i + 1, "wall_ms": wall,
                       "peak_parallel": peak_parallel(jobs), "output_sha256": hashes,
                       "queue_ms": [j["queue_ms"] for j in jobs],
                       "learning": [j["broker_evidence"].get("automatic_learning") for j in jobs],
                       "job_peak_parallel": [j["broker_evidence"].get("peak_gpu_children") for j in jobs],
                       "queue_reasons_us": [j["broker_evidence"].get("queue_reason_us") for j in jobs],
                       "declared_peak_mib": [j["broker_evidence"].get("declared_peak_mib") for j in jobs],
                       "peak_single_tree_bytes": max(peaks),
                       "peak_single_metal_bytes": max(allocations),
                       "clean": all(clean(pre, post, r) for r in records),
                       "metrics_before": pre, "metrics_after": post}
                data["trials"].append(row)
                save()
                print(mode, i + 1, round(wall), row["peak_parallel"], row["clean"], flush=True)
                if reference is None:
                    reference = hashes
                if hashes != reference:
                    raise RuntimeError("output_mismatch")
                if not row["clean"]:
                    raise RuntimeError("memory_risk")
            except (RuntimeError, OSError, subprocess.SubprocessError, KeyError, ValueError) as exc:
                data["stopped_reason"] = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
                save()
                raise
    data["summary"] = {mode: {
        "median_wall_ms": statistics.median(r["wall_ms"] for r in data["trials"] if r["version"] == mode),
        "median_peak_single_tree_bytes": statistics.median(r["peak_single_tree_bytes"] for r in data["trials"] if r["version"] == mode),
        "median_peak_single_metal_bytes": statistics.median(r["peak_single_metal_bytes"] for r in data["trials"] if r["version"] == mode),
        "peak_parallel": [r["peak_parallel"] for r in data["trials"] if r["version"] == mode],
    } for mode in binaries}
    save()


if __name__ == "__main__":
    main()
