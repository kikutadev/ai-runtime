#!/usr/bin/env python3
"""Compare independent image refinements with one request-oriented engine batch.

Run this program under ai-run. An isolated serial broker uses the existing
outer GPU lease; no other normal broker GPU job can interleave. The comparison
includes tokenizer, conditioning, denoise, VAE, PNG encoding and publication.
External desktop GPU activity is measured, not assumed controlled.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
from broker import server, rpc, metrics, clean, peak_parallel
from engine import file_digest

PROMPTS = ("A blue ceramic cup beside a window", "A red fox in a forest")
SEEDS = (42, 123)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("runtime", "baseline", "candidate", "components", "checkpoint", "latent", "output"):
        p.add_argument("--" + name, required=True, type=Path)
    p.add_argument("--source-width", required=True, type=int)
    p.add_argument("--source-height", required=True, type=int)
    p.add_argument("--width", type=int, required=True)
    p.add_argument("--height", type=int, required=True)
    p.add_argument("--repeats", type=int, default=1, choices=range(1, 5))
    p.add_argument("--compare-parallel", action="store_true", help="Also compare two independent jobs under memory-first admission")
    p.add_argument("--require-progress", action="store_true", help="Require one valid completion event per output")
    a = p.parse_args()
    if os.environ.get("AI_RUNTIME_GPU_LEASE_HELD") != "1":
        p.error("use ai-run LABEL -- python3 ...")
    if a.output.exists():
        p.error("output already exists")
    runtime, baseline, candidate, components, checkpoint, source = (
        str(getattr(a, name).resolve(strict=True)) for name in
        ("runtime", "baseline", "candidate", "components", "checkpoint", "latent"))
    os.environ.update(P_IMAGE_HALF_PREPARED="cpu8", P_IMAGE_Q4_CPU="1",
                      P_IMAGE_Q4_DIRECT="5", P_IMAGE_HALF_QK="0",
                      P_IMAGE_TEXT_PREFETCH="1", P_IMAGE_TEXT_PIPELINE="0",
                      P_IMAGE_VAE_PREFETCH="1", P_IMAGE_VAE_HALF="8",
                      P_IMAGE_VAE_BATCH="4", P_IMAGE_VAE_OVERLAP="64",
                      P_IMAGE_RESIDENT_BLOCKS="0", P_IMAGE_COMMAND_TIMING="1")
    result = {"workload": {"operation":"refinement", "width":a.width, "height":a.height,
                           "steps":1, "requests":len(PROMPTS), "seeds":SEEDS},
              "baseline_sha256":file_digest(Path(baseline)),
              "candidate_sha256":file_digest(Path(candidate)),
              "external_gpu_load_controlled":False, "trials":[], "stopped_reason":None}
    def save():
        a.output.write_text(json.dumps(result, indent=2) + "\n")
    reference = None
    with tempfile.TemporaryDirectory(prefix="air-request-render-") as directory:
        root = Path(directory)
        latent = root / "input.f32"
        subprocess.run([candidate, "resize-latent", source, str(a.source_width), str(a.source_height),
                        str(a.width), str(a.height), str(latent)], check=True, stdout=subprocess.DEVNULL)
        result["input_sha256"] = file_digest(latent)
        modes = ["independent", "parallel", "shared"] if a.compare_parallel else ["independent", "shared"]
        for rep in range(a.repeats):
            for mode in modes[rep % len(modes):] + modes[:rep % len(modes)]:
                pre = metrics(runtime)
                if pre["memory_pressure_raw"] != 1:
                    result["stopped_reason"] = "memory_pressure"
                    save()
                    return
                paths = [(root/f"{rep}-{mode}-{i}.png", root/f"{rep}-{mode}-{i}.f32") for i in range(len(PROMPTS))]
                requests = [dict(prompt=prompt, width=a.width, height=a.height, seed=seed,
                                 output=str(png), latent_output=str(out),
                                 refinement=dict(input=str(latent),steps=1))
                            for prompt, seed, (png, out) in zip(PROMPTS, SEEDS, paths)]
                if mode == "shared":
                    manifest = root / "requests.json"
                    manifest.write_text(json.dumps(requests))
                    commands = [[candidate, "render-batch", components, checkpoint, str(manifest)]]
                else:
                    commands = [[baseline, "refine-latent", components, checkpoint, r["prompt"],
                                 str(a.width), str(a.height), str(r["seed"]), r["output"],
                                 str(latent), "1", r["latent_output"]] for r in requests]
                jobs = []
                reports = []
                policy = None
                if mode == "parallel":
                    policy = {"admission":"memory_first","memory_budget_mib":8192,
                              "max_gpu_jobs":2,"reserve_free_mib":1024,"cache_credit_pct":25,
                              "live_reservation_credit_pct":25,
                              "profiles":{"render":{"solo_ms":10000,"peak_mib":2048,"max_cohort_jobs":2}}}
                with server(runtime, policy) as (sock, _, _):
                    ids = [rpc(sock, {"op":"submit", "argv":cmd, "cwd":str(root),
                                     "resource":"gpu", "priority":0, "record":"render-"+mode,
                                     "class":"render" if policy else None})["id"]
                           for cmd in commands]
                    for id_ in ids:
                        # Long inference waits are handled by the CLI, not the RPC's short socket timeout.
                        job = json.loads(subprocess.check_output([runtime, "wait", str(id_)],
                            env=dict(os.environ, AI_RUNTIME_STATE_DIR=str(sock.parent))))
                        if job["state"] != "succeeded":
                            result["stopped_reason"] = "engine_failed"
                            result["failed_mode"] = mode
                            save()
                            raise RuntimeError("render failed: " + Path(job["stderr"]).read_text()[-1200:])
                        jobs.append(job)
                        reports.extend(json.loads(line) for line in Path(job["stdout"]).read_text().splitlines())
                    records = [json.loads(f.read_text()) for f in (sock.parent/"history").glob("*.json")]
                post = metrics(runtime)
                if len(reports) != len(requests) or len(records) != len(commands):
                    raise RuntimeError("missing completion or history")
                hashes = [[file_digest(png), file_digest(out)] for png, out in paths]
                if reference is None:
                    reference = hashes
                first_submit = min(j["submitted_us"] for j in jobs)
                completion = []
                for job in jobs:
                    evidence = job["broker_evidence"]
                    progress = evidence.get("request_progress")
                    if progress and evidence.get("request_progress_status") == "complete":
                        completion.extend((job["started_us"]-first_submit+c["elapsed_us"])/1000
                                          for c in progress["completed"])
                if a.require_progress and len(completion) != len(requests):
                    result["stopped_reason"] = "missing_request_progress"
                    save()
                    return
                row = {"mode":mode,"repeat":rep+1,"output_sha256":hashes,
                       "outputs_exact":hashes==reference,
                       "wall_ms":(max(j["ended_us"] for j in jobs)-min(j["submitted_us"] for j in jobs))/1000,
                       "actual_parallel":peak_parallel(jobs),
                       "queue_ms":[j["queue_ms"] for j in jobs],
                       "request_completion_ms":completion,
                       "request_progress_status":[j["broker_evidence"].get("request_progress_status") for j in jobs],
                       "completion_ms":[(j["ended_us"]-min(k["submitted_us"] for k in jobs))/1000 for j in jobs],
                       "engine_request_seconds":[r["request_seconds"] for r in reports],
                       "shared_condition_seconds":reports[0].get("shared_condition_seconds"),
                       "peak_footprint_bytes":max(r["peak_footprint_bytes"] for r in reports),
                       "sum_process_peak_footprints_bytes":sum(max(r["peak_footprint_bytes"] for r in
                           (reports if mode == "shared" else [reports[i]])) for i in range(len(jobs))),
                       "max_sampled_host_gpu_bytes":max(r["during_run"]["max_gpu_allocated_bytes"] or 0 for r in records),
                       "engine_allocation":[j["broker_evidence"].get("engine_allocation") for j in jobs],
                       "clean":all(clean(pre,post,r) for r in records),
                       "metrics_before":pre,"metrics_after":post}
                result["trials"].append(row)
                if not row["outputs_exact"] or not row["clean"]:
                    result["stopped_reason"] = "output_mismatch" if not row["outputs_exact"] else "memory_risk"
                save()
                print(mode,round(row["wall_ms"]),row["actual_parallel"],row["outputs_exact"],row["clean"],flush=True)
                if result["stopped_reason"]:
                    return
                for pair in paths:
                    for path in pair:
                        path.unlink()


if __name__ == "__main__":
    main()
