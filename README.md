# ai-runtime

**A GPU scheduler for local AI on Apple Silicon.**

Coordinate image generation, video generation and local LLMs on the same Mac. Keep your existing engines, models and settings.

[日本語](README.ja.md) · [Technical guide (日本語)](docs/GUIDE.ja.md) · [Contributing](CONTRIBUTING.md) · [MIT License](LICENSE)

![Recorded queue replay: image generation, text encoding and a CPU-only job](docs/assets/queue-demo.gif)

*Recorded broker session: a 1024 × 1536, 4-step image render (10.60 s), text encoding (2.27 s) and a CPU sleep control (2.51 s), completed in 12.90 s. [Trace and generation settings](docs/assets/queue-demo.json).*

## Features

![Shared GPU lease, CPU work and local performance records](docs/assets/architecture.svg)

- **GPU lease:** OS-level advisory lock shared across existing CLIs. No model conversion required.
- **Performance records:** Queue time, run time, exit status, peak RSS, GPU/CPU load, memory pressure and swap growth.
- **Unified broker:** Priority queues, cancellation and automatic workload learning with adaptive admission. No per-model registration is needed.
- **Metal stage coordination:** An opt-in Rust/C API releases the GPU between completed command buffers so CPU work can overlap.

## Install

Apple Silicon Mac · Rust 1.89+ (tested on 1.96 and 1.99) · Xcode Command Line Tools.

```sh
git clone https://github.com/kikutadev/ai-runtime.git
cd ai-runtime
cargo install --path . --locked
```

## Usage

Start the broker with host-derived reservation limits, not a model registry. The default memory-first ceiling is 75% of physical RAM; fresh headroom and swap/pressure checks govern actual admission.

```sh
printf '%s\n' '{"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":6,"cache_credit_pct":25}' > policy.json
ai-runtime serve --policy policy.json
```

Use `ai-runtime serve` without a policy for serial GPU execution.

```sh
ai-runtime run --record image-job -- ./generate.sh
ai-runtime run --record llm-job -- llama-cli -m model.gguf \
  -p "Explain unified memory." -n 64 -ngl 99 --single-turn
```

All jobs enter the same queue. With adaptive memory enabled, previously unseen workloads start alone and learn their reservation from two consecutive qualified runs. Subsequent jobs automatically become eligible for a two-way trial. Repeated throughput measurements increase the limit one slot at a time or reduce it when a smaller cohort is faster, subject to the global budget and live memory checks. No manual profiles are required. Labels identify model, settings, resource envelope and indirect dependency versions; executable metadata distinguishes executable revisions. Request data paths do not fragment learning. Fixed versioned dependency files can be declared explicitly. `ai-runtime policy` shows the learned reservations. Noninteractive commands preserve arguments, environment, working directory, live stdout/stderr and exit status. Install the corresponding engines and models separately.

```sh
ai-runtime status
ai-runtime history
ai-runtime metrics --samples 5 --interval-ms 250
```

### Try without model weights

Run the second command in another terminal while the first is running.

```sh
ai-runtime run --record demo-a -- /bin/sleep 5
ai-runtime run --record demo-b -- /bin/sleep 1
```

The second job waits in the same queue. Use `--resource cpu` for CPU-only work.

## Benchmarks

Apple M1 Max · 32 GiB

![Synthetic Metal/CPU completion times at 32 dispatches per buffer: whole-process lease 205.10 ms, unregulated parallel 126.18 ms, direct stage lease 131.40 ms, cooperative broker 144.08 ms](docs/assets/benchmark.svg)

Synthetic Metal/CPU workload: four command-buffer sizes × five modes × five repetitions (100 trials, four modes plotted). [Full measurements](docs/assets/stage-benchmark.json).

| Measurement | Result |
| :--- | ---: |
| Stage lock acquire + release (uncontended, 10,000 iterations) | **0.708 µs** median |
| Broker IPC (empty queue query) | **52.4 µs** median |
| Idle broker process RSS | **5.77 MiB** |

IPC and RSS are separate broker measurements. RSS is not total memory consumption including GPU allocations.

### Real engines

| Workload | Comparison | Result |
| :--- | :--- | :--- |
| Image generation, 1024 × 1536, 4 steps | Existing lease → recorded execution | 10.576 → 10.357 s; byte-identical PNG, noise and latent |
| Text encoding + 1920 × 1088 VAE decode | Unregulated parallel → cooperative | 18.517 → 22.670 s; outputs identical |

One run per mode; external GPU load uncontrolled.

### Reproduce the Metal benchmark (no model weights)

```sh
cargo build --release --locked
mkdir -p target/benchmarks
xcrun swiftc -O -I include benchmarks/stage_probe.swift \
  target/release/libai_runtime.a -o target/benchmarks/stage-probe
python3 benchmarks/stage.py --runtime target/release/ai-runtime \
  --probe target/benchmarks/stage-probe --repeats 5
```

## Performance history

Recorded foreground execution and broker submissions share a local JSON history. Use `history` to compare successful-run median/P95, wait time, sampled GPU load, peak memory indicators and failures by workload label and execution mode.

| Job | Sleep duration | Queue time | Run time |
| :--- | ---: | ---: | ---: |
| job-a | 600 ms | 5 ms | 619 ms |
| job-b | 150 ms | 602 ms | 178 ms |

History excludes arguments, prompts, environment values and engine outputs. Broker stdout/stderr are stored in separate logs. No runtime uploads; manual retention.

## Execution modes

| Mode | Use |
| :--- | :--- |
| `run --record LABEL -- ...` | Standard synchronous broker client |
| `submit` | Asynchronous submission to the same broker |
| `direct` | Explicit standalone benchmark or interactive terminal command |
| `StageGate` / C ABI | Engine-level GPU stage coordination |

### Broker

```sh
ai-runtime serve
```

From another terminal:

```sh
ai-runtime submit --priority 5 --record example -- /bin/sleep 1
ai-runtime jobs
ai-runtime wait 1
ai-runtime shutdown
```

The broker uses a private Unix domain socket, kqueue and per-child resource accounting. Host metrics come from IOKit, Mach and sysctl. All cooperating jobs must share the state directory (default: `~/.ai-runtime`). Do not remove an active lock file.

## Scope

- GPU coordination is limited to participating processes. GPU counters are host-wide.
- The core is engine-agnostic. It manages ordinary commands and bounded resident workers; `examples/llama_session.py` is an optional integration example, not part of the runtime. [Real engine integration evidence](docs/assets/resident-llama.json). Model state, batching, and KV policy belong to the engine.
- Automatic profiling is available for ordinary GPU jobs. Stage coordination requires engine opt-in. Resident workers remain exclusive by default; explicitly qualified memory-first classes can coexist under the same reservation policy.
- Detached descendants, forced broker termination and recovery: see the [specification](docs/SPEC.md).
- Tested hardware: M1 Max / macOS.

## License

[MIT](LICENSE). No model weights included.
