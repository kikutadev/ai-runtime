#!/usr/bin/env python3
"""Replay independent real requests with changing data paths, not changing workload labels.

Manifest entries declare label (resource envelope and version), cwd, optional env,
and variants (input source, argv with {input}/{output}, artifact paths with {output}).
Each trial receives a new copy of its input; exact artifact hashes compare old/new.
No manual profiles or engine-specific scheduling rules are used.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import tempfile

from broker import server, rpc, metrics, clean
from engine import file_digest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", type=Path)
    p.add_argument("--production", action="store_true", help="Use ordinary ai-run with the installed broker")
    for key in ("candidate", "manifest", "output"):
        p.add_argument("--" + key, required=True, type=Path)
    p.add_argument("--waves", type=int, default=3, choices=range(1, 6))
    a = p.parse_args()
    if a.production:
        if a.baseline is not None or file_digest(a.candidate.resolve(strict=True)) != file_digest(Path(shutil.which("ai-runtime")).resolve(strict=True)):
            p.error("production requires installed candidate and no baseline")
        if os.environ.get("AI_RUNTIME_GPU_LEASE_HELD") == "1":
            p.error("do not nest production runs under an outer GPU lease")
    elif a.baseline is None or os.environ.get("AI_RUNTIME_GPU_LEASE_HELD") != "1":
        p.error("comparison requires baseline and outer ai-run")
    if a.output.exists():
        p.error("output exists")
    works = json.loads(a.manifest.read_text())
    if not 2 <= len(works) <= 4 or len({w["label"] for w in works}) != len(works):
        p.error("use two to four distinct workload labels")
    modes = ("candidate",) if a.production else ("baseline", "candidate")
    runtimes = {name: str(getattr(a, name).resolve(strict=True)) for name in modes}
    policy = {"admission": "memory_first", "adaptive_memory": True,
              "memory_budget_mib": 24576, "max_gpu_jobs": 6,
              "reserve_free_mib": 1024, "cache_credit_pct": 25,
              "live_reservation_credit_pct": 25, "backfill_max_jobs": 1}
    data = {"labels": [w["label"] for w in works],
            "policy": "installed_unchanged" if a.production else policy,
            "runtime_sha256": {k: file_digest(Path(v)) for k, v in runtimes.items()},
            "engine_sha256": {w["label"]: file_digest(Path(w["variants"][0]["argv"][0]))
                              for w in works},
            "external_gpu_load_controlled": False, "trials": [], "stopped_reason": None}
    def save():
        a.output.write_text(json.dumps(data, indent=2) + "\n")
    with tempfile.TemporaryDirectory(prefix="air-workload-replay-") as tmp, ExitStack() as stack:
        root = Path(tmp)
        if a.production:
            state = Path(os.environ.get("AI_RUNTIME_STATE_DIR", Path.home()/".ai-runtime"))
            brokers = {"candidate": (state/"broker.sock", dict(os.environ), None)}
        else:
            brokers = {name: stack.enter_context(server(runtime, policy))
                       for name, runtime in runtimes.items()}
        schedule = [[i] for _ in range(2) for i in range(len(works))]
        schedule += [list(range(len(works))) for _ in range(a.waves)]
        for wave, indices in enumerate(schedule):
            for name in modes if wave % 2 == 0 else modes[::-1]:
                runtime = runtimes[name]
                sock, env, _ = brokers[name]
                pre = metrics(runtime)
                if pre["memory_pressure_raw"] != 1:
                    data["stopped_reason"] = "memory_pressure"
                    save()
                    return
                files = set((sock.parent/"history").glob("*.json"))
                ids, artifacts, clients = [], [], []
                try:
                    existing = {j["id"] for j in rpc(sock, {"op":"jobs"})} if a.production else set()
                    for i in indices:
                        work = works[i]
                        variant = work["variants"][wave % len(work["variants"])]
                        directory = root / f"{wave}-{name}-{i}"
                        directory.mkdir()
                        source = Path(variant["input"]).resolve(strict=True)
                        inp = directory / ("request" + source.suffix)
                        shutil.copyfile(source, inp)
                        out = directory / "result"
                        def expand(s):
                            return s.replace("{input}", str(inp)).replace("{output}", str(out))
                        argv = [expand(s) for s in variant["argv"]]
                        environment = dict(os.environ, **work.get("env", {}))
                        environment.pop("AI_RUNTIME_IDENTITY_FILES", None)
                        environment["PYTHONDONTWRITEBYTECODE"] = "1"
                        if a.production:
                            clients.append(subprocess.Popen(["ai-run", work["label"], "--", *argv],
                                env=environment, cwd=work["cwd"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
                        else:
                            ids.append(rpc(sock, {"op": "submit", "argv": argv,
                                "cwd": work["cwd"], "resource": "gpu", "priority": 0,
                                "record": work["label"], "environment": environment})["id"])
                        artifacts.append([Path(expand(s)) for s in variant["artifacts"]])
                    if a.production:
                        if any(client.wait(timeout=600) != 0 for client in clients):
                            raise RuntimeError("production inference failed")
                        new = [j for j in rpc(sock, {"op":"jobs"}) if j["id"] not in existing]
                        rows = []
                        for i in indices:
                            matches = [j for j in new if j["label"] == works[i]["label"]]
                            if len(matches)!=1:
                                raise RuntimeError("ambiguous production job")
                            rows.append(matches[0])
                    else:
                        rows = [json.loads(subprocess.check_output([runtime, "wait", str(id_)],
                                env=env, timeout=600)) for id_ in ids]
                    if not all(r["state"] == "succeeded" for r in rows):
                        raise RuntimeError("engine failed: "+str([(r["label"], r["state"]) for r in rows]))
                    post = metrics(runtime)
                    records = [json.loads(f.read_text()) for f in
                               set((sock.parent/"history").glob("*.json"))-files]
                    if a.production:
                        records = [r for r in records if r["label"] in {works[i]["label"] for i in indices}]
                    assert len(records) == len(rows)
                    jobs = []
                    for r, outputs in zip(rows, artifacts):
                        e = r["broker_evidence"]
                        rec = next(x for x in records if x["label"] == r["label"])
                        jobs.append({"label": r["label"], "key": e.get("automatic_key"),
                                     "class": r["class"], "learning": e.get("automatic_learning"),
                                     "reservation_mib": e.get("declared_peak_mib"),
                                     "peak_gpu_children": e.get("peak_gpu_children"),
                                     "queue_ms": r["queue_ms"], "run_ms": r["run_ms"],
                                     "runtime_revision":rec.get("runtime_revision"),
                                     "started_us":r["started_us"], "ended_us":r["ended_us"],
                                     "response_ms": (r["ended_us"]-r["submitted_us"])/1000,
                                     "queue_reasons": e.get("queue_reason_us"),
                                     "admission_shortfalls": e.get("admission_shortfalls"),
                                     "tree": rec.get("tree_footprint"),
                                     "engine_allocation": e.get("engine_allocation"),
                                     "host_growth_bytes": e.get("solo_host_gpu_growth_bytes"),
                                     "output_sha256": [file_digest(f) for f in outputs]})
                    item = {"wave": wave, "mode": name, "mixed": len(indices)>1,
                            "wall_ms": (max(r["ended_us"] for r in rows)-min(r["submitted_us"] for r in rows))/1000,
                            "jobs": jobs, "clean": all(clean(pre, post, r) for r in records),
                            "pairwise_overlap_ms": {(jobs[i]["label"]+" / "+jobs[j]["label"]):
                                max(0,min(jobs[i]["ended_us"],jobs[j]["ended_us"])-max(jobs[i]["started_us"],jobs[j]["started_us"]))/1000
                                for i in range(len(jobs)) for j in range(i+1,len(jobs))},
                            "metrics_before": pre, "metrics_after": post}
                    data["trials"].append(item)
                    save()
                    print(name, wave, round(item["wall_ms"]), [(j["label"], j["learning"],
                          j["class"] is not None, j["peak_gpu_children"], j["queue_ms"])
                          for j in jobs], item["clean"], flush=True)
                    other = next((t for t in data["trials"] if t["wave"] == wave and t["mode"] != name), None)
                    if other is not None and [j["output_sha256"] for j in jobs] != [j["output_sha256"] for j in other["jobs"]]:
                        data["stopped_reason"] = "output_mismatch"
                        save()
                        return
                    if not item["clean"]:
                        data["stopped_reason"] = "memory_risk"
                        save()
                        return
                except BaseException as exc:
                    data["stopped_reason"] = type(exc).__name__ + ": " + str(exc)[:160]
                    save()
                    for client in clients:
                        if client.poll() is None:
                            client.terminate()
                            client.wait(timeout=10)
                    for id_ in ids:
                        try:
                            rpc(sock, {"op": "cancel", "id": id_})
                        except (OSError, RuntimeError):
                            pass
                    raise
        data["summary"] = {}
        for name in runtimes:
            rows = [t for t in data["trials"] if t["mode"] == name]
            mixed = [t for t in rows if t["mixed"]]
            jobs = [j for t in mixed for j in t["jobs"]]
            data["summary"][name] = {
                "unique_keys_per_label": {w["label"]: len({j["key"] for t in rows for j in t["jobs"] if j["label"] == w["label"]}) for w in works},
                "qualified_mixed_jobs": sum(j["class"] is not None for j in jobs),
                "overlapping_mixed_jobs": sum((j["peak_gpu_children"] or 0) > 1 for j in jobs),
                "median_mixed_wall_ms": statistics.median(t["wall_ms"] for t in mixed),
                "median_response_ms": statistics.median(j["response_ms"] for j in jobs),
                "median_wait_ms": statistics.median(j["queue_ms"] for j in jobs)}
        save()
        print(data["summary"], flush=True)


if __name__ == "__main__":
    main()
