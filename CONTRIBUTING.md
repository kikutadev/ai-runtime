# Contributing

ai-runtime coordinates cooperating local AI engines on macOS. It must preserve engine arguments, outputs and exit status; performance changes need evidence, not just higher GPU utilization.

## Build and test

On an Apple Silicon Mac with Rust and the Xcode Command Line Tools:

```sh
cargo fmt --check
cargo test --locked
python3 -m unittest discover -s benchmarks -p 'test_replay_queue.py'
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
```

No model downloads are required for these tests. To identify a clean source revision in performance history, build with:

```sh
AI_RUNTIME_REVISION="$(git rev-parse --short HEAD)" cargo build --release --locked
```

Do not reuse the same revision identifier for different working-tree changes. The optional identifier is compiled into the executable; an ordinary build records a missing revision rather than guessing.

## Source map

| Path | Responsibility |
| --- | --- |
| `src/lib.rs`, `include/` | GPU lease, stage gate, engine integration and C ABI |
| `src/main.rs` | Foreground CLI |
| `src/supervisor.rs` | Child supervision and scheduled execution |
| `src/broker.rs` | Local IPC, admission, lifecycle |
| `src/planner.rs` | Profile-based planning and rolling admission |
| `src/telemetry.rs` | Native host metrics |
| `src/history.rs`, `src/history/report.rs` | Local records and read-only aggregation |
| `tests/`, `benchmarks/` | Regression tests and reproducible measurements |

## Performance changes

Use the [benchmark guide](docs/GUIDE.ja.md) to compare direct execution, serial execution, unrestricted concurrency and runtime scheduling. Record engine revision, workload settings, warm/cold conditions, repeat count, external load and output equivalence. Report unfavorable results too. Real GPU workloads must be evaluated separately from synthetic probes.

`ai-runtime history --since-hours 24` provides local operational evidence, grouped by workload, resource, source, runtime version and optional revision. Start-load bands are descriptive, not a causal estimate of interference. Missing measurements are not zero; always report sample counts.

Use a private, isolated `AI_RUNTIME_STATE_DIR` for tests to avoid interfering with active workloads. Do not commit raw operational histories, engine output logs, private paths, prompts, credentials, or model weights.

See [specification](docs/SPEC.md) for existing contracts and [plan](docs/PLAN.md) for research questions. Keep changes focused and add regression coverage for lifecycle changes.
