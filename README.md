# ai-runtime

**Coordinate independent local AI workloads on Apple Silicon.**

Run existing image generation, video, LLM, and other inference commands without changing their model settings. A shared GPU lease prevents cooperating jobs from fighting over the same GPU. A local broker adds priority queues, telemetry and opt-in, profile-guided concurrency.

[日本語](README.ja.md) · [Specification](docs/SPEC.md) · [Roadmap](docs/PLAN.md)

## Install

Early preview (v0.0 release candidate). macOS on Apple Silicon, Rust 1.89+ (minimum declared; tested with 1.96 and 1.99 toolchains). Xcode Command Line Tools are required. No Python or model weights are required to run the CLI.

```sh
cargo install --path . --locked
ai-runtime --version
ai-runtime --help
```

## Run your existing engine

```sh
ai-runtime run --record my-model-profile -- /path/to/engine generate ...
ai-runtime history
ai-runtime metrics --samples 5 --interval-ms 250
```

Use a non-sensitive label describing the model, resolution, precision and settings. Recording preserves arguments, standard streams and exit status. GPU jobs wait on a shared OS-level advisory lock. CPU-only commands can use `--resource cpu`. The default state directory is `~/.ai-runtime`; all participating engines must use the same directory. Do not remove or replace an active lock file.

```text
Existing CLI A ──┐
Existing CLI B ──┼── shared GPU lease / optional broker ── Metal
Existing CLI C ──┘                │
                          local execution history
```

The history records wait and execution time, exit status, peak process RSS, sampled host GPU/CPU utilization, memory pressure and swap growth. It does not store prompts, command arguments, environment values or outputs. The separate broker stdout/stderr logs may contain engine output. There is no upload or automatic retry.

## Text generation (LLMs)

Independent local LLM CLI commands use the same GPU lease and recorded execution path as image generation. For example, with an installed llama.cpp CLI and a local GGUF model:

```sh
ai-runtime run --record llm-gguf-example -- llama-cli -m model.gguf -p "Explain unified memory." -n 64 -ngl 99
```

MLX-LM single-shot generation can be wrapped in the same way. These are integration examples, not measured LLM benchmarks. Long-lived servers (including Ollama and llama-server) need request-level completion-aware integration; wrapping only an HTTP client does not control the server's GPU work. LLM-specific measurements such as time to first token, decode tokens/s and KV cache residency are not yet collected by the runtime.

## Optional local broker

```sh
ai-runtime serve
# In another terminal:
ai-runtime submit --record example -- /bin/sleep 1
ai-runtime jobs
ai-runtime wait 1
ai-runtime history
ai-runtime shutdown
```

The broker uses a private Unix domain socket and a kqueue event loop. It supports priority, cancellation, queue aging, per-child memory measurement and up to three GPU jobs with an explicitly calibrated policy. GPU concurrency is one by default. Existing engine-specific schedulers remain independent.

The experimental Rust/C stage API allows an engine to hold the shared lease only while GPU commands are in flight. It requires explicit integration and completion synchronization. See [the Japanese technical guide](README.ja.md) for profiles, batch planning, rolling admission, Rust/C/Swift integration and reproducible benchmarks.

## Measurements

Exploratory measurements on an M1 Max with 32 GiB unified memory:

| Workload | Baseline | With runtime | Result |
|---|---:|---:|---|
| Native image generation, 1024 × 1536, 4 steps | 10.576 s | 10.357 s | PNG, initial noise and latent byte-identical |
| Two synthetic Metal/CPU jobs | 211.66 ms (whole-process lease) | 123.53 ms (cooperative broker) | Sampled numeric error 0 |
| Same synthetic workload, unregulated parallel | 124.37 ms | 123.53 ms (cooperative broker) | No established advantage |
| Mixed real text encoding / 1920 × 1088 decoding | 18.517 s (unregulated parallel) | 22.670 s (cooperative) | Cooperative slower; outputs identical |

The real image tests are single observations, not a statistically established speedup. The synthetic Metal results are medians of five runs for the selected command-buffer granularity. External load was not fully controlled. Peak RSS and GPU driver allocations are distinct measurements, not additive estimates of unified memory.

Reproduce scheduler overhead and synthetic Metal benchmarks without downloading any model:

```sh
cargo build --release --locked
python3 benchmarks/broker.py --runtime target/release/ai-runtime --repeats 5
mkdir -p target/benchmarks
xcrun swiftc -O benchmarks/metal_probe.swift -o target/benchmarks/metal-probe
python3 benchmarks/broker.py --runtime target/release/ai-runtime --probe target/benchmarks/metal-probe --repeats 5
cargo test --locked
```

## Limitations

- This is an advisory coordinator, not a GPU driver or a hardware memory partition. Nonparticipating applications are not controlled.
- Independent foreground commands are the recommended initial use. A long-lived or asynchronous inference server requires an explicit completion-aware integration.
- Detached descendants, forced broker termination, terminal job control and automatic recovery are not fully managed. No GPU command preemption is claimed.
- GPU telemetry uses best-effort macOS driver statistics. Missing metrics are null; system-wide samples are not per-process GPU measurements.
- History retention is manual. Profile-guided concurrency and stage coordination are experimental. Automatic performance learning and scheduling from observed history are not enabled.
- Other Apple Silicon generations, macOS versions and non-macOS systems have not been qualified.

## License

MIT. See [LICENSE](LICENSE). Dependencies retain their own licenses. No model weights are included.
