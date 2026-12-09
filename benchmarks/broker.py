#!/usr/bin/env python3
"""Measure broker IPC, resident RSS and batch performance on macOS."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from itertools import combinations_with_replacement
import json
import os
from pathlib import Path
import random
import socket
import statistics
import subprocess
import tempfile
import time


def cli(*args, runtime="ai-runtime"):
    return json.loads(subprocess.check_output([str(runtime), *args], timeout=10))


def metrics(runtime="ai-runtime"):
    return {k: v for k, v in cli("metrics", "--samples", "1", runtime=runtime).items()
            if not k.startswith("gpu_last_submission")}


def idle(runtime="ai-runtime"):
    return subprocess.check_output([str(runtime), "status"], text=True, timeout=10).strip() == "idle"


def clean(before, after, record):
    """Missing memory observations are not evidence of a clean trial."""
    during = record.get("during_run") or {}
    counters = (before.get("swapout_pages"), after.get("swapout_pages"),
                before.get("swap_used_bytes"), after.get("swap_used_bytes"),
                during.get("first_swapout_pages"), during.get("max_swapout_pages"))
    return (all(type(v) is int and v >= 0 for v in counters)
            and before.get("memory_pressure_raw") == after.get("memory_pressure_raw") == 1
            and counters[0] == counters[1]
            and counters[3] <= counters[2]
            and during.get("max_pressure_raw") == 1
            and counters[4] == counters[5])


def rpc(path, request):
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(30)
        sock.connect(str(path))
        sock.sendall(json.dumps(request).encode() + b"\n")
        with sock.makefile("rb") as stream:
            data = stream.readline(8 * 1024 * 1024 + 1)
            if not data.endswith(b"\n") or len(data) > 8 * 1024 * 1024:
                raise RuntimeError("invalid or oversized broker response")
            response = json.loads(data)
    if not response["ok"]:
        raise RuntimeError(response["error"])
    return response["result"]


@contextmanager
def server(runtime, policy=None, state_root=None):
    with (tempfile.TemporaryDirectory(prefix="air-bench-", dir="/tmp")
          if state_root is None else nullcontext(state_root)) as root:
        root = Path(root)
        path = root / "broker.sock"
        env = {**os.environ, "AI_RUNTIME_STATE_DIR": str(root)}
        argv = [runtime, "serve"]
        if policy is not None:
            profile = root / "policy.json"
            profile.write_text(json.dumps(policy))
            argv += ["--policy", str(profile)]
        proc = subprocess.Popen(argv, env=env, stdout=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 5
            while True:
                try:
                    rpc(path, {"op": "jobs"})
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    if proc.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError("broker startup failed")
                    time.sleep(.01)
            yield path, env, proc
        finally:
            if proc.poll() is None:
                try:
                    rpc(path, {"op": "shutdown"})
                except (OSError, RuntimeError):
                    proc.terminate()
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            if proc.returncode != 0:
                raise RuntimeError(f"broker exit {proc.returncode}")


def elapsed_ms(start):
    return (time.perf_counter() - start) * 1000


def direct(commands, parallel):
    def one(argv):
        return subprocess.run(argv, capture_output=True, check=True, timeout=30).stdout
    start = time.perf_counter()
    if parallel:
        with ThreadPoolExecutor(max_workers=len(commands)) as pool:
            outputs = list(pool.map(one, commands))
    else:
        outputs = [one(cmd) for cmd in commands]
    return elapsed_ms(start), outputs


def broker_batch(path, commands, classes=None, *, record=None, environment=None):
    start = time.perf_counter()
    ids = [rpc(path, {"op": "submit", "argv": cmd, "cwd": os.getcwd(),
                      "resource": "gpu", "priority": 0,
                      "class": classes[i] if classes else None,
                      "record": record, "environment": environment})["id"]
           for i, cmd in enumerate(commands)]
    done = [rpc(path, {"op": "wait", "id": id_}) for id_ in ids]
    wall = elapsed_ms(start)
    if any(job["state"] != "succeeded" for job in done):
        raise RuntimeError("job failed")
    return wall, [Path(job["stdout"]).read_bytes() for job in done], done


def peak_parallel(jobs):
    """Count overlapping broker-observed [start, end) lifetimes."""
    if not jobs or any(j.get("started_us") is None or j.get("ended_us") is None for j in jobs):
        return None
    events = [(j["started_us"], 1) for j in jobs if j["started_us"] < j["ended_us"]]
    events += [(j["ended_us"], -1) for j in jobs if j["started_us"] < j["ended_us"]]
    active = peak = 0
    for _, delta in sorted(events):
        active += delta
        peak = max(peak, active)
    return peak


def distribution(values):
    ordered = sorted(values)
    return {"median_ms": statistics.median(values),
            "p95_ms": ordered[(len(ordered) * 95 + 99) // 100 - 1],
            "min_ms": ordered[0], "max_ms": ordered[-1]}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    p.add_argument("--probe", type=Path)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--memory-first", action="store_true", help="compare unmeasured groups under the same memory budget")
    p.add_argument("--jobs", type=int, default=6, choices=range(2,9),
                   help="number of alternating jobs")
    p.add_argument("--memory-first-budget-mib", type=int,
                   help="override the memory-first group budget only")
    p.add_argument("--reserve-free-mib", type=int, default=1024)
    p.add_argument("--cache-credit-pct", type=int, choices=range(1,51),
                   help="add a second memory-first policy with discounted cache headroom")
    p.add_argument("--live-reservation-credit-pct", type=int, choices=range(1,51),
                   help="compare live outstanding reservations against memory-first")
    args = p.parse_args()
    if (args.cache_credit_pct or args.live_reservation_credit_pct) and not args.memory_first:
        p.error("memory credit options require --memory-first")
    if args.reserve_free_mib < 0 or (args.memory_first_budget_mib is not None and args.memory_first_budget_mib < 1):
        p.error("invalid memory budget or reserve")
    if not 3 <= args.repeats <= 20:
        p.error("repeats must be 3..20")
    runtime = str(args.runtime.resolve(strict=True))
    rng = random.Random(7)
    def metrics():
        return json.loads(subprocess.check_output([runtime, "metrics"], timeout=5))
    initial = metrics()
    if args.probe:
        probe = str(args.probe.resolve(strict=True))
        settings = {"low": (64, 64, 1), "high": (32, 64, 128)}
        commands = {k: [probe, *map(str, v)] for k, v in settings.items()}
        cases = [(k,) for k in settings] + list(combinations_with_replacement(settings, 2)) + list(combinations_with_replacement(settings, 3))
        samples = {case: [] for case in cases}
        for cmd in commands.values():
            direct([cmd], False)
        for _ in range(args.repeats):
            order = cases[:]
            rng.shuffle(order)
            for case in order:
                wall, outputs = direct([commands[k] for k in case], len(case) > 1)
                for out in outputs:
                    assert json.loads(out)["max_abs_error"] < .0001
                samples[case].append(wall)
        profiles = {k: {"solo_ms": statistics.median(samples[(k,)]),
                        "peak_mib": 2 * v[0] + 128} for k, v in settings.items()}
        groups = [{"classes": list(case), "wall_ms": statistics.median(samples[case])}
                  for case in cases if len(case) > 1]
        policy = {"memory_budget_mib": 1024, "profiles": profiles, "groups": groups}
        classes = ["low", "high", "low", "high", "low", "high"]
    else:
        commands = {"long": ["/bin/sleep", ".4"], "short": ["/bin/sleep", ".12"]}
        profiles = {"long": {"solo_ms": 400, "peak_mib": 100},
                    "short": {"solo_ms": 120, "peak_mib": 100}}
        policy = {"memory_budget_mib": 200, "profiles": profiles,
                  "groups": [{"classes": ["long", "short"], "wall_ms": 400}]}
        classes = ["long", "short", "short", "short", "long", "short"]
    classes = (classes * ((args.jobs + len(classes) - 1)//len(classes)))[:args.jobs]
    workload = [commands[k] for k in classes]
    from contextlib import ExitStack
    with ExitStack() as stack:
        serial, env, proc = stack.enter_context(server(runtime))
        profiled, _, _ = stack.enter_context(server(runtime, policy))
        if args.memory_first:
            memory_policy = {**policy, "admission": "memory_first", "max_gpu_jobs": args.jobs,
                             "reserve_free_mib": args.reserve_free_mib, "groups": []}
            if args.memory_first_budget_mib is not None:
                memory_policy["memory_budget_mib"] = args.memory_first_budget_mib
            memory_first, _, _ = stack.enter_context(server(runtime, memory_policy))
            if args.cache_credit_pct:
                cache_policy = {**memory_policy, "cache_credit_pct": args.cache_credit_pct}
                cache_first, _, _ = stack.enter_context(server(runtime, cache_policy))
            if args.live_reservation_credit_pct:
                live_policy = {**memory_policy, "cache_credit_pct": args.cache_credit_pct or 0,
                               "live_reservation_credit_pct": args.live_reservation_credit_pct}
                live_first, _, _ = stack.enter_context(server(runtime, live_policy))
        ipc = []
        cli = []
        for _ in range(100):
            start = time.perf_counter()
            rpc(serial, {"op": "jobs"})
            ipc.append(elapsed_ms(start))
        for _ in range(30):
            start = time.perf_counter()
            subprocess.run([runtime, "jobs"], env=env, check=True,
                           stdout=subprocess.DEVNULL, timeout=5)
            cli.append(elapsed_ms(start))
        rss = int(subprocess.check_output(["/bin/ps", "-o", "rss=", "-p", str(proc.pid)]).strip())
        modes = {"direct_serial": lambda: (*direct(workload, False), None),
                 "direct_all_parallel": lambda: (*direct(workload, True), None),
                 "broker_serial": lambda: broker_batch(serial, workload),
                 "broker_profiled": lambda: broker_batch(profiled, workload, classes)}
        if args.memory_first:
            modes["broker_memory_first"] = lambda: broker_batch(memory_first, workload, classes)
            if args.cache_credit_pct:
                modes["broker_cache_first"] = lambda: broker_batch(cache_first, workload, classes)
            if args.live_reservation_credit_pct:
                modes["broker_live_reservation"] = lambda: broker_batch(live_first, workload, classes)
        results = {mode: [] for mode in modes}
        for _ in range(args.repeats):
            order = list(modes)
            rng.shuffle(order)
            for mode in order:
                pre = metrics()
                wall, outputs, jobs = modes[mode]()
                post = metrics()
                if len(outputs) != len(workload):
                    raise RuntimeError("missing outputs")
                max_error = max(json.loads(out)["max_abs_error"] for out in outputs) if args.probe else None
                results[mode].append({"wall_ms": wall, "max_error": max_error,
                                      "queue_ms": [j["queue_ms"] for j in jobs] if jobs else None,
                                      "peak_parallel": peak_parallel(jobs),
                                      "live_reservation_credit_mib": [j.get("broker_evidence",{}).get("live_reservation_credit_mib") for j in jobs] if jobs else None,
                                      "gpu_before": pre["gpu_busy_pct"], "gpu_after": post["gpu_busy_pct"],
                                      "free_before_bytes": pre.get("memory_free_bytes"),
                                      "free_after_bytes": post.get("memory_free_bytes"),
                                      "file_backed_before_bytes": pre.get("memory_file_backed_bytes"),
                                      "inactive_before_bytes": pre.get("memory_inactive_bytes"),
                                      "swapout_before": pre.get("swapout_pages"),
                                      "swapout_after": post.get("swapout_pages"),
                                      "pressure_before": pre["memory_pressure_raw"],
                                      "pressure_after": post["memory_pressure_raw"],
                                      "swap_before": pre["swap_used_bytes"],
                                      "swap_after": post["swap_used_bytes"]})
        rss_after = int(subprocess.check_output(["/bin/ps", "-o", "rss=", "-p", str(proc.pid)]).strip())
    print(json.dumps({
        "workload": "synthetic_metal" if args.probe else "synthetic_sleep_not_gpu",
        "policy": policy, "memory_first_policy": memory_policy if args.memory_first else None,
        "cache_first_policy": cache_policy if args.cache_credit_pct else None,
        "live_reservation_policy": live_policy if args.live_reservation_credit_pct else None,
        "ipc": distribution(ipc), "cli": distribution(cli),
        "broker_rss_kib_idle": rss, "broker_rss_kib_after": rss_after,
        "results": {k: distribution([r["wall_ms"] for r in v]) for k,v in results.items()},
        "samples": results, "metrics_before": initial, "metrics_after": metrics(),
    }, indent=2))


if __name__ == "__main__":
    main()
