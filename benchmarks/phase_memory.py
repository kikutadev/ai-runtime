#!/usr/bin/env python3
"""Compare engine phase memory observations, without enabling reservation release.

The workload is a fixed one-step P-Image refinement, not a full-size render.
The output evidence contains hashes and counters, not prompts or local paths.
"""
import argparse
import hashlib
import math
import json
import os
import signal
from pathlib import Path
import subprocess
import tempfile

MIB = 1024 * 1024


def summarize_phase(metrics):
    """Separate boundary drops, subsequent sampled peaks and lifetime maxima."""
    phases = metrics.get("phase_memory")
    if not isinstance(phases, dict) or not all(k in phases for k in ("denoise", "vae")):
        return {"status": "phase_observation_missing"}
    def counter(value):
        return type(value) is int and value >= 0

    def valid_phase(p):
        if not isinstance(p,dict) or not counter(p.get("samples")) or p["samples"] < 3:
            return False
        if p.get("missing_footprint_samples") != 0:
            return False
        for name in ("max_sampled_footprint_bytes","max_sampled_metal_bytes"):
            if not counter(p.get(name)):
                return False
        for edge in ("start","end"):
            point=p.get(edge)
            if not isinstance(point,dict) or not all(counter(point.get(k)) for k in (
                    "current_footprint_bytes","metal_allocated_bytes","peak_footprint_bytes")):
                return False
            if (point["current_footprint_bytes"] > p["max_sampled_footprint_bytes"]
                    or point["metal_allocated_bytes"] > p["max_sampled_metal_bytes"]):
                return False
        return p["end"]["peak_footprint_bytes"] >= p["start"]["peak_footprint_bytes"]

    if not counter(metrics.get("peak_footprint_bytes")) or not all(
            valid_phase(phases[name]) for name in ("denoise","vae")):
        return {"status":"incomplete_observation"}
    d, v = phases["denoise"], phases["vae"]
    summary = {"status": "sampled_only",
            "boundary_footprint_drop_bytes": d["end"]["current_footprint_bytes"] - v["start"]["current_footprint_bytes"],
            "boundary_metal_drop_bytes": d["end"]["metal_allocated_bytes"] - v["start"]["metal_allocated_bytes"],
            "vae_sampled_footprint_bytes": v["max_sampled_footprint_bytes"],
            "vae_sampled_metal_bytes": v["max_sampled_metal_bytes"],
            "vae_lifetime_peak_growth_bytes": max(0, v["end"]["peak_footprint_bytes"] - v["start"]["peak_footprint_bytes"]),
            "post_vae_lifetime_peak_growth_bytes": max(0, metrics["peak_footprint_bytes"] - v["end"]["peak_footprint_bytes"]),
            "reservation_eligible": False}
    encode = metrics.get("encode_start_memory")
    if isinstance(encode,dict) and counter(encode.get("current_footprint_bytes")):
        summary["encode_boundary_footprint_drop_bytes"] = v["end"]["current_footprint_bytes"]-encode["current_footprint_bytes"]
        summary["encode_start_footprint_bytes"] = encode["current_footprint_bytes"]
    return summary


def small_geometry(source_width,source_height):
    if min(source_width,source_height)<64:
        raise ValueError("invalid source geometry")
    divisor=math.gcd(source_width,source_height)
    w,h=32*(source_width//divisor),32*(source_height//divisor)
    scale=max(1,512//max(w,h),math.ceil(64/min(w,h)))
    w,h=w*scale,h*scale
    if max(w,h)>1024:
        raise ValueError("source aspect ratio requires a different small benchmark latent")
    return w,h


def digest(path):
    with path.open("rb") as f:
        h=hashlib.sha256()
        for chunk in iter(lambda:f.read(1024*1024),b""):
            h.update(chunk)
        return h.hexdigest()


def run(a):
    def cli(*args):
        return json.loads(subprocess.check_output([a.runtime, *args], timeout=10))
    env = {k: v for k, v in os.environ.items() if not k.startswith("P_IMAGE_")}
    env.update(P_IMAGE_HALF_PREPARED="cpu8", P_IMAGE_Q4_CPU="1",
               P_IMAGE_Q4_DIRECT="5", P_IMAGE_HALF_QK="0",
               P_IMAGE_TEXT_PREFETCH="1", P_IMAGE_VAE_PREFETCH="1",
               P_IMAGE_VAE_HALF="8", P_IMAGE_VAE_BATCH="4",
               P_IMAGE_VAE_OVERLAP="64", P_IMAGE_RESIDENT_BLOCKS="0")
    width,height=small_geometry(a.source_width,a.source_height)
    result = {"workload": {"width": width, "height": height, "steps": 1,
                          "seed": 42, "preset": "q4-fast equivalent low-level refinement"},
              "external_gpu_load_controlled": False, "trials": [], "stopped_reason": None}
    with tempfile.TemporaryDirectory(prefix="air-phase-") as tmp:
        t = Path(tmp)
        latent = t / "input.f32"
        subprocess.run([str(a.after), "resize-latent", str(a.latent),
                        str(a.source_width), str(a.source_height), str(width), str(height), str(latent)],
                       check=True, stdout=subprocess.DEVNULL, env=env, timeout=10)
        result["input_sha256"] = digest(latent)
        for name, binary in (("before", a.before), ("after", a.after)):
            old = cli("jobs")
            if any(j["state"] not in ("succeeded","failed","cancelled") for j in old):
                result["stopped_reason"] = "broker_busy"
                break
            pre = cli("metrics", "--samples", "1")
            if pre["memory_pressure_raw"] != 1 or pre["memory_free_bytes"] < 512*MIB:
                result["stopped_reason"] = "memory_pressure_or_low_free"
                break
            png, out = t / (name + ".png"), t / (name + ".f32")
            label = f"p-image-phase-refine-{width}x{height}-q4-" + name
            cmd = ["ai-run", label, "--", str(binary), "refine-latent",
                   str(a.components), str(a.checkpoint), "A blue ceramic cup",
                   str(width), str(height), "42", str(png), str(latent), "1", str(out)]
            with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, env=env, start_new_session=True) as proc:
                try:
                    stdout, stderr = proc.communicate(timeout=120)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGTERM)
                    try:
                        proc.communicate(timeout=5)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                        proc.communicate()
                    result["stopped_reason"] = "timeout"
                    break
            if proc.returncode:
                result["stopped_reason"] = "engine_failed"
                break
            try:
                metrics=json.loads(stdout.strip().splitlines()[-1])
            except (ValueError,IndexError):
                result["stopped_reason"]="invalid_engine_metrics"
                break
            if not isinstance(metrics,dict):
                result["stopped_reason"]="invalid_engine_metrics"
                break
            post = cli("metrics", "--samples", "1")
            ids = {j["id"] for j in old}
            new = [j for j in cli("jobs") if j["id"] not in ids]
            if len(new) != 1 or new[0]["state"] != "succeeded":
                result["observed_new_job_count"]=len(new)
                result["stopped_reason"] = "unexpected_broker_jobs"
                break
            # Diagnostics contain transient metrics only, not output paths.
            fields = ("width","height","steps","condition_seconds","denoise_seconds",
                      "decode_seconds","request_seconds","memory_high_water_by_stage",
                      "peak_footprint_bytes","phase_memory","vae_precision","vae_batch","encode_seconds","encode_start_memory")
            row = {"version": name, "binary_sha256": digest(binary),
                   "image_sha256": digest(png), "latent_sha256": digest(out),
                   "engine_metrics": {k: metrics[k] for k in fields if k in metrics},
                   "phase_summary": summarize_phase(metrics),
                   "metrics_before": {k: v for k, v in pre.items() if not k.startswith("gpu_last_submission")},
                   "metrics_after": {k: v for k, v in post.items() if not k.startswith("gpu_last_submission")},
                   "broker_job": {k: new[0][k] for k in ("state","queue_ms","run_ms","broker_evidence")}}
            result["trials"].append(row)
            if (post["memory_pressure_raw"] != 1 or post["swapout_pages"] != pre["swapout_pages"]
                    or post["swap_used_bytes"] > pre["swap_used_bytes"]):
                result["stopped_reason"] = "memory_risk"
                break
            a.output.write_text(json.dumps(result, indent=2)+"\n")
        if len(result["trials"]) == 2:
            first, second = result["trials"]
            result["outputs_exact"] = all(first[k] == second[k] for k in ("image_sha256","latent_sha256"))
            if not result["outputs_exact"]:
                result["stopped_reason"] = "artifact_mismatch"
        a.output.write_text(json.dumps(result, indent=2)+"\n")
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime",default="ai-runtime")
    for flag in ("before","after","components","checkpoint","latent","output"):
        p.add_argument("--"+flag,type=Path,required=True)
    p.add_argument("--source-width",type=int,required=True)
    p.add_argument("--source-height",type=int,required=True)
    a=p.parse_args()
    if a.output.exists():
        p.error("output already exists")
    for field in ("before","after","components","checkpoint","latent"):
        setattr(a,field,getattr(a,field).resolve(strict=True))
    d=run(a)
    print(json.dumps({"trials":len(d["trials"]),"stopped_reason":d["stopped_reason"],
                      "outputs_exact":d.get("outputs_exact"),
                      "phase_summary":[r["phase_summary"] for r in d["trials"]]}))
    if d["stopped_reason"]:
        raise SystemExit(1)


if __name__=="__main__":
    main()
