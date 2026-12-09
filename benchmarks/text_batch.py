#!/usr/bin/env python3
"""Compare independent P-Image condition requests against packed token batching.

All GPU work goes through ai-run. No model copies or policy changes.
Per-prompt output bytes must match the serial reference exactly.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import statistics
import tempfile

from broker import peak_parallel
from engine import timed
from text_pipeline import cli, metrics, idle, clean

PROMPTS = ("A blue ceramic cup", "A red fox in a forest",
           "Moonlight over water", "A blue ceramic cup")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--engine", type=Path, required=True)
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--repeats", type=int, choices=range(1, 6), default=3)
    p.add_argument("--resume", action="store_true", help="Resume a clean interrupted comparison with the same engine")
    a = p.parse_args()
    engine = a.engine.resolve(strict=True)
    model = a.model.resolve(strict=True)
    if a.output.exists() != a.resume:
        p.error("use --resume only for an existing interrupted comparison")
    hist = Path(os.environ.get("AI_RUNTIME_STATE_DIR", Path.home() / ".ai-runtime")) / "history"
    env = dict(os.environ, P_IMAGE_TEXT_PREFETCH="1", P_IMAGE_TEXT_PIPELINE="0",
               P_IMAGE_COMMAND_TIMING="1")
    data = {"workload": "Four independent P-Image text conditioning requests; mixed lengths and one duplicate",
            "prompt_count": len(PROMPTS), "engine_sha256": hashlib.sha256(engine.read_bytes()).hexdigest(),
            "external_gpu_load_controlled": False, "trials": [], "stopped_reason": None}
    reference = None
    if a.resume:
        previous = json.loads(a.output.read_text())
        if (previous["engine_sha256"] != data["engine_sha256"]
                or previous["stopped_reason"] not in ("broker_busy", "unexpected_broker_jobs")
                or any(not r["outputs_exact"] or not r["clean"] for r in previous["trials"])):
            p.error("cannot resume incompatible or unclean comparison")
        data = previous
        data.setdefault("interrupted_attempts", []).append(data["stopped_reason"])
        data["stopped_reason"] = None
        reference = data["trials"][0]["hashes"] if data["trials"] else None

    def save():
        a.output.write_text(json.dumps(data, indent=2) + "\n")

    def trial(mode, warmup=False):
        nonlocal reference
        if not idle():
            return "broker_busy"
        pre = metrics()
        policy = cli("policy")
        mib = 1048576
        headroom = (pre["memory_free_bytes"] // mib
                    + min(pre["memory_inactive_bytes"], pre["memory_file_backed_bytes"])
                    // mib * policy["cache_credit_pct"] // 100)
        # The queue may hold more work than fits at once. The broker
        # applies the actual reservation and pressure constraints.
        required = policy["reserve_free_mib"] + 1536
        if pre["memory_pressure_raw"] != 1 or headroom < required:
            return f"insufficient_headroom:{headroom}/{required}"
        old = {j["id"] for j in cli("jobs")}
        files = {f.name for f in hist.glob("*.json")}
        label = "p-image-condition-packed4" if mode == "batch" else "p-image-condition-single-short"
        with tempfile.TemporaryDirectory(prefix="air-text-batch-") as temp:
            root = Path(temp)
            def one(i):
                path = root / f"{i}.f32"
                timed(["ai-run", label, "--", str(engine), "condition", str(model),
                       PROMPTS[i], str(path)], env, 120, broker=True)
                return path.read_bytes()
            if mode == "batch":
                out = root / "batch.f32"
                timed(["ai-run", label, "--", str(engine), "condition-batch", str(model),
                       str(out), *PROMPTS], env, 120, broker=True)
                packed = out.read_bytes()
            elif mode == "parallel":
                with ThreadPoolExecutor(max_workers=len(PROMPTS)) as pool:
                    parts = list(pool.map(one, range(len(PROMPTS))))
            else:
                parts = [one(i) for i in range(len(PROMPTS))]
        post = metrics()
        new = [j for j in cli("jobs") if j["id"] not in old]
        rs = [json.loads(f.read_text()) for f in hist.glob("*.json") if f.name not in files]
        n = 1 if mode == "batch" else len(PROMPTS)
        if len(new) != n or len(rs) != n or any(j["label"] != label or j["state"] != "succeeded" for j in new):
            return "unexpected_broker_jobs"
        if mode == "batch":
            report = json.loads(Path(new[0]["stdout"]).read_text())
            lengths = report["token_lengths"]
            if len(lengths) != len(PROMPTS) or any(l < 1 for l in lengths) or len(packed) != sum(lengths)*5120*4:
                return "invalid_batch_output"
            parts = []
            offset = 0
            for length in lengths:
                end = offset + length*5120*4
                parts.append(packed[offset:end])
                offset = end
        else:
            lengths = [len(b)//(5120*4) for b in parts]
            if any(not b or len(b)%(5120*4) for b in parts):
                return "invalid_single_output"
        hashes = [hashlib.sha256(b).hexdigest() for b in parts]
        if reference is None:
            reference = hashes
        exact = hashes == reference and hashes[0] == hashes[-1]
        row = {"mode":mode, "warmup":warmup, "tokens":lengths, "hashes":hashes,
               "outputs_exact":exact, "clean":all(clean(pre,post,r) for r in rs),
               "actual_parallel":peak_parallel(new),
               "wall_ms":(max(j["ended_us"] for j in new)-min(j["submitted_us"] for j in new))/1000,
               "metrics_before":pre, "metrics_after":post,
               "jobs":[{k:j[k] for k in ("state","run_ms","queue_ms","broker_evidence")} for j in new],
               "history":[{k:r[k] for k in ("tree_footprint","at_start","during_run","runtime_revision")} for r in rs]}
        data["trials"].append(row)
        save()
        print(mode, warmup, round(row["wall_ms"]), row["actual_parallel"], exact, row["clean"], flush=True)
        if not exact:
            return "output_mismatch"
        if not row["clean"]:
            return "memory_risk"
        if any(not j["broker_evidence"].get("engine_allocation",{}).get("command_timing") for j in new):
            return "missing_timing"
        return None

    # Explicit warm-up also obtains a per-request reference and permits normal
    # automatic broker learning before comparing parallel admission.
    order = [("serial", True), ("batch", True)]
    for i in range(a.repeats):
        modes = ["serial","parallel","batch"]
        order.extend((m,False) for m in modes[i%3:]+modes[:i%3])
    if [(r["mode"],r["warmup"]) for r in data["trials"]] != order[:len(data["trials"])]:
        p.error("completed trial order does not match requested comparison")
    for mode,warmup in order[len(data["trials"]):]:
        try:
            reason = trial(mode,warmup)
        except (RuntimeError, ValueError, KeyError, OSError) as exc:
            reason = type(exc).__name__
        if reason:
            data["stopped_reason"] = reason
            save()
            print(reason,flush=True)
            return
    data["summary"] = {}
    for mode in ("serial","parallel","batch"):
        rows = [r for r in data["trials"] if r["mode"] == mode and not r["warmup"]]
        data["summary"][mode] = {
            "median_wall_ms":statistics.median(r["wall_ms"] for r in rows),
            "median_sum_gpu_ms":statistics.median(sum(j["broker_evidence"]["engine_allocation"]["command_timing"]["gpu_ms"] for j in r["jobs"]) for r in rows),
            "median_sum_allocation_samples":statistics.median(sum(j["broker_evidence"]["engine_allocation"]["allocation_samples"] for j in r["jobs"]) for r in rows),
            "median_max_single_tree_peak_bytes":statistics.median(max(max(h["tree_footprint"].get("peak_sampled_sum_bytes") or 0,h["tree_footprint"].get("largest_observed_lifetime_peak_bytes") or 0) for h in r["history"]) for r in rows),
            "max_actual_parallel":max(r["actual_parallel"] for r in rows),
        }
    save()
    print(json.dumps(data["summary"]),flush=True)


if __name__ == "__main__":
    main()
