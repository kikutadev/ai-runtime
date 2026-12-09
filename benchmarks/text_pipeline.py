#!/usr/bin/env python3
"""Compare synchronous threaded prefetch against bounded Metal submission.

Real P-Image text conditioning, exact output identity, no model copies.
Uses ai-run for all GPU jobs. Stops on other broker submissions or memory risk.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile

from engine import timed


def cli(*args):
    return json.loads(subprocess.check_output(["ai-runtime", *args], timeout=10))


def metrics():
    return {k: v for k, v in cli("metrics", "--samples", "1").items()
            if not k.startswith("gpu_last_submission")}


def idle():
    return subprocess.check_output(["ai-runtime", "status"], text=True).strip() == "idle"


def clean(before, after, record):
    during = record["during_run"]
    return (before["memory_pressure_raw"] == after["memory_pressure_raw"] == 1
            and before["swapout_pages"] == after["swapout_pages"]
            and after["swap_used_bytes"] <= before["swap_used_bytes"]
            and during["max_pressure_raw"] == 1
            and during["first_swapout_pages"] == during["max_swapout_pages"])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--engine", type=Path, required=True)
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--repeats", type=int, default=3, choices=range(1, 9))
    a = p.parse_args()
    engine = a.engine.resolve(strict=True)
    model = a.model.resolve(strict=True)
    if a.output.exists():
        p.error("output already exists")
    state = Path(os.environ.get("AI_RUNTIME_STATE_DIR", Path.home() / ".ai-runtime"))
    hist = state / "history"
    data = {"workload": "P-Image Qwen3-VL text condition, fixed prompt",
            "engine_sha256": hashlib.sha256(engine.read_bytes()).hexdigest(),
            "external_gpu_load_controlled": False, "trials": [],
            "stopped_reason": None}
    def save():
        a.output.write_text(json.dumps(data, indent=2) + "\n")
    def trial(mode):
        if not idle():
            return "broker_busy"
        before = metrics()
        policy = cli("policy")
        mib = 1048576
        # Conservative preflight for a previously measured ~1 GiB text reservation.
        # Do not change global admission policy for a comparison.
        credit = policy.get("cache_credit_pct", 0)
        reserve = policy.get("reserve_free_mib", 1024)
        headroom = (before["memory_free_bytes"] // mib
                    + min(before["memory_inactive_bytes"], before["memory_file_backed_bytes"])
                    // mib * credit // 100)
        if before["memory_pressure_raw"] != 1 or headroom < reserve + 1536:
            return f"insufficient_headroom:{headroom}/{reserve+1536}"
        old = {j["id"] for j in cli("jobs")}
        files = {f.name for f in hist.glob("*.json")}
        label = "p-image-condition-pipeline-" + mode
        env = dict(os.environ, P_IMAGE_TEXT_PREFETCH="1",
                   P_IMAGE_TEXT_PIPELINE="1" if mode == "pipeline" else "0",
                   P_IMAGE_COMMAND_TIMING="1")
        with tempfile.TemporaryDirectory(prefix="air-text-pipeline-") as temp:
            artifact = Path(temp) / "condition.f32"
            elapsed = timed(["ai-run", label, "--", str(engine), "condition",
                             str(model), "A blue ceramic cup", str(artifact)],
                            env, 120, broker=True)
            digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
        after = metrics()
        new = [j for j in cli("jobs") if j["id"] not in old]
        rs = [json.loads(f.read_text()) for f in hist.glob("*.json") if f.name not in files]
        ours = [j for j in new if j.get("label") == label]
        records = [r for r in rs if r.get("label") == label]
        if len(ours) != 1 or len(records) != 1 or ours[0]["state"] != "succeeded":
            return "unexpected_broker_jobs"
        job = ours[0]
        rec = records[0]
        report = json.loads(Path(job["stdout"]).read_text())
        timing = report["command_timing"]
        if not timing or timing["completed"] != 39 or timing["missing_gpu_times"]:
            return "incomplete_command_timing"
        row = {"mode": mode, "hash": digest, "tokens": report["tokens"],
               "condition_seconds": report["condition_seconds"], "client_wall_ms": elapsed["wall_ms"],
               "command_timing": timing, "run_ms": job["run_ms"],
               "queue_ms": job["queue_ms"], "clean": clean(before, after, rec),
               "other_jobs": len(new) - 1, "metrics_before": before,
               "metrics_after": after,
               "history": {k: rec[k] for k in ("tree_footprint", "at_start", "during_run",
                                             "runtime_revision", "broker_evidence")}}
        data["trials"].append(row)
        save()
        print(mode, round(row["run_ms"], 1), timing, row["clean"], flush=True)
        if not row["clean"]:
            return "memory_risk"
        if len({r["hash"] for r in data["trials"]}) != 1:
            return "output_mismatch"
        if len(new) != 1 or len(rs) != 1:
            return "unexpected_broker_jobs"
        if not rec["broker_evidence"].get("engine_allocation"):
            return "missing_engine_allocation"
        return None

    for i in range(a.repeats):
        for mode in (("threaded", "pipeline") if i % 2 == 0 else ("pipeline", "threaded")):
            try:
                reason = trial(mode)
            except (RuntimeError, subprocess.SubprocessError, KeyError, ValueError) as exc:
                reason = type(exc).__name__
            if reason:
                data["stopped_reason"] = reason
                save()
                print(reason, flush=True)
                return
    data["summary"] = {}
    for mode in ("threaded", "pipeline"):
        rows = [r for r in data["trials"] if r["mode"] == mode]
        data["summary"][mode] = {
            "median_run_ms": statistics.median(r["run_ms"] for r in rows),
            "median_host_wait_ms": statistics.median(r["command_timing"]["host_wait_ms"] for r in rows),
            "median_gpu_ms": statistics.median(r["command_timing"]["gpu_ms"] for r in rows),
            "median_allocation_samples": statistics.median(
                r["history"]["broker_evidence"]["engine_allocation"]["allocation_samples"] for r in rows),
            "median_peak_footprint_bytes": statistics.median(
                max(r["history"]["tree_footprint"].get("peak_sampled_sum_bytes") or 0,
                    r["history"]["tree_footprint"].get("largest_observed_lifetime_peak_bytes") or 0) for r in rows),
            "median_peak_metal_bytes": statistics.median(
                r["history"]["broker_evidence"]["engine_allocation"]["peak_allocated_bytes"] for r in rows),
        }
    save()
    print(json.dumps(data["summary"]), flush=True)


if __name__ == "__main__":
    main()
