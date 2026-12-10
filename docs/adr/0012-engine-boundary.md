# 0012 — Host resource ownership and engine-owned inference

> Historical decision: scheduling/API portions superseded by [ADR 0013](0013-simple-memory-fit.md).

Status: Accepted. Clarifies and supersedes the model-specific implementation milestones in ADR 0011.

## Context

The broker is a host-wide resource manager. Real P-Image and llama-server experiments proved request completion and worker lifetime contracts. Their numerical speedups came from engine-side reuse, not from new broker algorithms. A model-specific roadmap and shipping the llama adapter as a runtime executable blurred that distinction.

## Decision

- Core runtime owns admission, process groups and GPU leases, host observation, full-lifetime reservations, completion and cancellation, and resource arbitration.
- Engines own all model identities/settings, requests' meaning, batching, weights, tensors, KV/cache policies, precision, GPU commands, and output quality. No model parsing, HTTP/chat protocol, or kernel code in the core. Optional adapters are external reference clients/workers in examples, not required runtime binaries. Preserve real engine benchmarks as integration evidence.
- A resident worker may explicitly select an operator-qualified existing memory-first class covering its maximum entire lifetime. Unknown workers remain exclusive. Keep the whole reservation through idle; do not credit a release based only on request completion. Allow compatible independent jobs through the existing admission policy; drain at the next request boundary when a competing GPU job cannot be admitted. Do not teach ordinary service-time adaptation from resident lifetimes. Risk/overrun feedback still applies.
- Future resource renegotiation requires explicit engine cooperation at synchronized boundaries, measured release and a grant before expansion. Neither cache eviction nor GPU phase implementation belongs in the broker.

## Alternatives

A universal model runtime would duplicate existing engines. Automatically infer resident demand from opaque CLI labels or idle footprint would undercount future allocations. Closing every resident at every arrival wastes reusable state even when independent jobs fit. Reuse the existing policy and lifecycle rather than create a second scheduler. Explicit session profiles are opt-in until representative measurements qualify them; ordinary CLI auto-learning remains unchanged.
