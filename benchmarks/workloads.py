#!/usr/bin/env python3
"""Compare real, deterministic commands serially and concurrently.

Manifest: list of {label, memory_mib, argv, cwd, env?, artifacts}, with
{output} replaced by a private per-trial output prefix. memory_mib must
come from an existing benchmark. No models or inputs are copied here.
Run under ai-run to hold the outer GPU lock for isolated comparisons.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=1, choices=range(1, 6))
    a = parser.parse_args()
    if os.environ.get("AI_RUNTIME_GPU_LEASE_HELD") != "1":
        parser.error("run under ai-run")
    if a.output.exists():
        parser.error("output exists")
    runtime = str(a.runtime.resolve(strict=True))
    works = json.loads(a.manifest.read_text())
    if not 2 <= len(works) <= 8 or len({w["label"] for w in works}) != len(works):
        parser.error("two to eight distinct labels required")
    models = {w["label"]: w["memory_mib"] for w in works}
    data = {"models_mib": models, "runtime_sha256": digest(runtime),
            "engine_sha256": {w["label"]: digest(w["argv"][0]) for w in works},
            "external_gpu_load_controlled": False, "trials": [], "stopped_reason": None}

    def save():
        a.output.write_text(json.dumps(data, indent=2) + "\n")

    with tempfile.TemporaryDirectory(prefix="air-fit-", dir="/tmp") as tmp:
        root = Path(tmp)
        state = root / "state"
        state.mkdir(mode=0o700)
        policy = root / "policy.json"
        policy.write_text(json.dumps({"models": models}))
        env = dict(os.environ, AI_RUNTIME_STATE_DIR=str(state))
        env.pop("AI_RUNTIME_GPU_LEASE_HELD", None)
        proc = subprocess.Popen([runtime, "serve", "--policy", str(policy)], env=env,
                                stdout=subprocess.DEVNULL)
        active = []

        def cli(*args, environment=env, cwd=None):
            return json.loads(subprocess.check_output([runtime, *args], env=environment, cwd=cwd))

        def metrics():
            return {k: v for k, v in cli("metrics").items() if not k.startswith("gpu_last_submission")}

        try:
            deadline = time.monotonic() + 5
            while not (state / "broker.sock").exists():
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("broker startup failed")
                time.sleep(.02)
            cli("policy")
            for repeat in range(a.repeats):
                modes = ("serial", "parallel") if repeat % 2 == 0 else ("parallel", "serial")
                for mode in modes:
                    before = metrics()
                    if before["memory_pressure_raw"] != 1:
                        data["stopped_reason"] = "memory_pressure"
                        save()
                        return
                    files = set((state / "history").glob("*.json"))
                    rows = []
                    outputs = []
                    active = []
                    begin = time.monotonic()
                    for i, work in enumerate(works):
                        out = root / f"{repeat}-{mode}-{i}"
                        out.mkdir()
                        prefix = str(out / "result")
                        def expand(s):
                            return s.replace("{output}", prefix)
                        child_env = dict(env, **work.get("env", {}))
                        child_env.pop("AI_RUNTIME_GPU_LEASE_HELD", None)
                        row = cli("submit", "--record", work["label"], "--", *map(expand, work["argv"]),
                                  environment=child_env, cwd=work.get("cwd"))
                        active.append(str(row["id"]))
                        outputs.append([Path(expand(x)) for x in work["artifacts"]])
                        if mode == "serial":
                            rows.append(cli("wait", active[-1]))
                    if mode == "parallel":
                        rows = [cli("wait", id_) for id_ in active]
                    wall = (time.monotonic() - begin) * 1000
                    after = metrics()
                    records = [json.loads(f.read_text()) for f in set((state / "history").glob("*.json")) - files]
                    if len(records) != len(works) or any(r["state"] != "succeeded" for r in rows):
                        raise RuntimeError("incomplete real workload")
                    by_label = {r["label"]: r for r in records}
                    jobs = []
                    for row, artifacts in zip(rows, outputs):
                        rec = by_label[row["label"]]
                        jobs.append({"label": row["label"], "queue_ms": row["queue_ms"],
                                     "run_ms": row["run_ms"], "started_us": row["started_us"],
                                     "ended_us": row["ended_us"], "memory": row["broker_evidence"],
                                     "tree": rec["tree_footprint"], "during_run": rec["during_run"],
                                     "runtime_revision": rec["runtime_revision"],
                                     "outputs": [digest(f) for f in artifacts]})
                    clean = (before["memory_pressure_raw"] == after["memory_pressure_raw"] == 1
                             and before["swapout_pages"] == after["swapout_pages"]
                             and after["swap_used_bytes"] <= before["swap_used_bytes"]
                             and all(j["during_run"]["max_pressure_raw"] == 1
                                     and j["during_run"]["max_swapout_pages"] == j["during_run"]["first_swapout_pages"]
                                     and j["during_run"]["max_swap_bytes"] <= j["during_run"]["first_swap_bytes"]
                                     for j in jobs))
                    overlap = {x["label"] + " / " + y["label"]:
                               max(0, min(x["ended_us"], y["ended_us"]) - max(x["started_us"], y["started_us"])) / 1000
                               for i, x in enumerate(jobs) for y in jobs[i+1:]}
                    trial = {"repeat": repeat+1, "mode": mode, "wall_ms": wall, "jobs": jobs,
                             "overlap_ms": overlap, "clean": clean, "metrics_before": before, "metrics_after": after}
                    data["trials"].append(trial)
                    other = next((t for t in data["trials"] if t["repeat"] == repeat+1 and t["mode"] != mode), None)
                    if other and [j["outputs"] for j in jobs] != [j["outputs"] for j in other["jobs"]]:
                        data["stopped_reason"] = "output_mismatch"
                    elif not clean:
                        data["stopped_reason"] = "memory_risk"
                    save()
                    print(mode, round(wall), overlap, "clean", clean, flush=True)
                    if data["stopped_reason"]:
                        return
                    active.clear()
        except BaseException as exc:
            data["stopped_reason"] = type(exc).__name__
            save()
            raise
        finally:
            for id_ in active:
                try:
                    cli("cancel", id_)
                except (OSError, subprocess.SubprocessError):
                    pass
            if proc.poll() is None:
                try:
                    cli("shutdown")
                except (OSError, subprocess.SubprocessError):
                    proc.terminate()
                proc.wait(timeout=10)


if __name__ == "__main__":
    main()
