# 0013 — Measured memory fit, not reservation policy

Status: Accepted, 2026-12-10.

## Context

The previous scheduler accumulated profile qualification, learned concurrency, live reservation negotiation and resident/stage APIs. Production observations showed that even learned workloads often remained serial. Known model/configuration peaks were already available through measurements. The user requested a complete redesign centered on fit, wait, completion and measurement.

## Decision

Use one memory table keyed by a stable workload label, sourced from previous observations and optional existing benchmark values. Schedule the first fitting queued job in priority/arrival order using one current capacity calculation. Unknown workloads run alone. Preserve lifecycle, process groups, common lock and measurement. Remove learning checkpoints, class selection, cache-dependent backfill, stage negotiation and resident worker protocol. Model internals remain engine-owned.

## Alternatives and consequences

Keeping the previous planner and relaxing thresholds would preserve the unnecessary complexity. Pure free-memory-only launching would ignore future allocations of known workloads. Simple measured peaks and host pressure/headroom are approximate, not OS enforcement. A mislabeled workload or uninstrumented host allocation growth can affect estimates; simultaneous execution may reduce throughput and continuous smaller arrivals can delay larger jobs. Measure before adding controls. Historical data and implementations remain in Git; do not maintain two production schedulers.

Supersedes the scheduling portions of ADRs 0002–0004, 0006–0007 and 0008–0012. The shared entrypoint and process ownership decisions remain.
