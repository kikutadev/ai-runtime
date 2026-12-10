# 0011 — Request-oriented inference, not process-count optimization

> Historical decision: scheduling/API portions superseded by [ADR 0013](0013-simple-memory-fit.md).

Status: Accepted (target architecture; each capability is enabled only after its own end-to-end validation).

## Context

After the host-ceiling deployment, the next 12 recorded GPU jobs all ran at peak concurrency 1. Earlier mixed LLM/image admission regressed total time and first output. Conversely, four packed P-Image conditioning requests completed in 1.850 s versus 3.178 s with independent processes, with identical outputs. The unit of useful work is a logical request, not a process. A scheduler outside engines cannot safely discover their memory lifetimes, combine tensors, or stop submitted GPU commands.

Relevant prior art: [Orca](https://www.usenix.org/conference/osdi22/presentation/yu) (iteration scheduling), [PagedAttention](https://arxiv.org/abs/2309.06180) (block-level KV ownership/sharing), [Sarathi-Serve](https://www.usenix.org/conference/osdi24/presentation/agrawal) (bounded prefill interleaving), [Metal residency sets](https://developer.apple.com/documentation/Metal/simplifying-gpu-resource-management-with-residency-sets) (explicit GPU resource residency). These are design references, not evidence of portability or a claim that the mechanisms already exist here.

## Decision

- Keep the existing single broker as the sole host admission and lifecycle owner. Do not introduce a competing daemon or change arbitrary command semantics. Legacy opaque commands keep whole-job leases.
- Engines own model identity, actual tensors, KV/latent state, and numerically safe batching. The engine declares supported operations and bounds; an explicit request manifest can carry multiple independent requests. Outputs and completion are per request; any reuse is based on exact model/configuration/input identity, not filenames or labels alone.
- First prove real end-to-end reuse in one engine: pack conditioning across independent image requests, reuse the mapped core checkpoint and runtime while finishing each image independently; do not claim denoiser weight reuse across images until implemented. Keep per-request allocation scopes bounded. Run under the existing ai-run lease; no automatic joining of unrelated CLI calls.
- Next implement a broker-owned session lifecycle: worker startup and exit, bounded queue, per-request results/cancellation, idle reclaim, resident vs transient memory accounting. An engine may batch or retain weights only within a granted envelope. Release transient capacity only after completed GPU work and observed/declared relinquishment; retain resident capacity until actual release or worker exit. A worker must never hold an unbounded idle GPU lease.
- At that boundary expose completed iterations/command buffers and explicit remaining memory demand. Choose request packing, serial, or overlapping CPU/I/O/GPU work using measured throughput and tail latency under pressure; do not make global scheduling decisions from peak process count. Preserve native engine optimizations; no common tensor/kernel framework, no hard dependency on a specific engine, no private Metal APIs.
- Acceptance: same inputs/settings/outputs, practical long/short LLM conversations plus image full-pipeline mixed workloads, repeated controlled comparisons against best serial/independent baseline, logical completed work, queue-inclusive P95/TTFT, total completion time, physical footprint, pressure/swap, failure/cancel behavior. Do not promote performance paths on synthetic tests alone.

## Alternatives

Continue tweaking reservations and backfill: useful for opaque commands, but cannot remove duplicate model loads or control in-flight iterations. Universal kernel runtime: duplicates engine work and forces a low common denominator. Always-on external servers: incomplete admission, memory and cancellation ownership. Keep a narrow engine contract and extend only the proven execution boundary. This requires engine cooperation; unsupported workloads remain opaque and cannot inherit claimed benefits.
