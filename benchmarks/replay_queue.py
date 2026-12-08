#!/usr/bin/env python3
"""Replay successful foreground GPU arrivals on a single non-preemptive slot.

Uses observed durations as service times, not as evidence of isolated GPU speed.
No command arguments, labels or individual records are emitted.
"""
import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import statistics


@dataclass(frozen=True)
class Job:
    arrival: int
    service: int
    key: tuple
    ordinal: int


def load_history(root):
    jobs, excluded = [], Counter()
    for path in sorted((root / "history").glob("*.json")):
        try:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
                raise ValueError("invalid record file")
            r = json.loads(path.read_bytes())
            if not isinstance(r, dict) or r.get("schema") != 1:
                raise ValueError("invalid schema")
            if r.get("source", "foreground") != "foreground" or r.get("resource") != "gpu":
                excluded["other_source_or_resource"] += 1
                continue
            if r.get("state") != "succeeded":
                excluded["not_successful"] += 1
                continue
            arrival, service = r.get("submitted_unix_ms"), r.get("run_ms")
            key = (r.get("label"), r.get("runtime_version"), r.get("runtime_revision"))
            if (type(arrival) is not int or arrival < 0 or type(service) is not int
                    or service <= 0 or not all(isinstance(x, str) and x for x in key[:2])
                    or (key[2] is not None and not isinstance(key[2], str))):
                raise ValueError("missing timing or identity")
            jobs.append(Job(arrival, service, key, len(jobs)))
        except (OSError, ValueError, TypeError):
            excluded["unreadable_or_invalid"] += 1
    return sorted(jobs, key=lambda j: (j.arrival, j.ordinal)), excluded


def distribution(values):
    if not values:
        return {"count": 0, "mean_ms": None, "median_ms": None, "p95_ms": None, "max_ms": None}
    values = sorted(values)
    return {"count": len(values), "mean_ms": statistics.mean(values),
            "median_ms": statistics.median(values),
            "p95_ms": values[math.ceil(.95 * len(values)) - 1], "max_ms": values[-1]}


def replay(jobs, mode, min_samples=2, short_ms=10000):
    if not jobs:
        return {"jobs": 0}
    pending = []
    completed = defaultdict(list)
    waits, responses, short_responses = [], [], []
    prediction_errors = []
    i = 0
    now = jobs[0].arrival
    decisions_with_choice = 0
    choices_with_estimates = 0
    changed_fifo_choices = 0
    while i < len(jobs) or pending:
        if not pending and i < len(jobs):
            now = max(now, jobs[i].arrival)
        while i < len(jobs) and jobs[i].arrival <= now:
            pending.append(jobs[i])
            i += 1

        def estimate(job):
            if mode == "oracle_aged":
                return job.service
            if mode == "historical_aged" and len(completed[job.key]) >= min_samples:
                return statistics.median(completed[job.key])
            return math.inf

        def rank(job):
            # Equal base priority in the replay; same 5-second aging as broker.
            return (-((now - job.arrival) // 5000),
                    estimate(job), job.arrival, job.ordinal)

        chosen = min(pending, key=rank)
        if len(pending) > 1:
            decisions_with_choice += 1
            if any(math.isfinite(estimate(j)) for j in pending):
                choices_with_estimates += 1
            if chosen != min(pending, key=lambda j: (j.arrival, j.ordinal)):
                changed_fifo_choices += 1
        predicted = estimate(chosen)
        if mode == "historical_aged" and math.isfinite(predicted):
            prediction_errors.append(abs(predicted - chosen.service))
        pending.remove(chosen)
        wait = now - chosen.arrival
        now += chosen.service
        waits.append(wait)
        responses.append(wait + chosen.service)
        if chosen.service <= short_ms:
            short_responses.append(wait + chosen.service)
        # Only expose service time after this simulated job has finished.
        completed[chosen.key].append(chosen.service)
    return {"jobs": len(jobs), "makespan_ms": now - jobs[0].arrival,
            "queue": distribution(waits), "response": distribution(responses),
            "short_response": distribution(short_responses),
            "decisions_with_choice": decisions_with_choice,
            "choices_with_estimates": choices_with_estimates,
            "changed_fifo_choices": changed_fifo_choices,
            "historical_absolute_prediction_error": distribution(prediction_errors)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=Path(os.environ.get(
        "AI_RUNTIME_STATE_DIR", str(Path.home() / ".ai-runtime"))))
    parser.add_argument("--min-samples", type=int, default=2)
    parser.add_argument("--short-ms", type=int, default=10000)
    args = parser.parse_args()
    if args.min_samples < 1 or args.short_ms < 1:
        parser.error("min-samples and short-ms must be positive")
    if not (args.state_dir / "history").is_dir():
        parser.error("history directory not found")
    jobs, excluded = load_history(args.state_dir)
    print(json.dumps({"model": "serial_nonpreemptive_replay_not_hardware_benchmark",
                      "min_samples": args.min_samples, "short_ms": args.short_ms,
                      "included": len(jobs), "excluded": dict(excluded),
                      "policies": {m: replay(jobs, m, args.min_samples, args.short_ms)
                                   for m in ("fifo", "historical_aged", "oracle_aged")}}, indent=2))


if __name__ == "__main__":
    main()
