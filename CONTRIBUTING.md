# Contributing

The runtime starts existing inference commands. Scheduling is based on measured memory and host capacity, not model-specific rules.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked -- --test-threads=1
AI_RUNTIME_REVISION="$(git rev-parse HEAD)" cargo build --release --locked
```

`src/scheduler.rs` contains the memory fit calculation; `src/broker/runtime.rs` owns running and waiting processes. IPC, supervision, native telemetry and history are separated from that decision. No model downloads are required for tests. Compare actual engines using [the guide](docs/GUIDE.ja.md). Preserve outputs, record wall time and observed memory, and do not claim a speed gain without a fair baseline. Use private state for comparison and do not upload personal paths, model weights, commands, prompts or local logs.

[Specification](docs/SPEC.md) · [Plan](docs/PLAN.md)
