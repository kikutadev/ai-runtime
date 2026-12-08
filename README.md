# ai-runtime

**A GPU scheduler for local AI on Apple Silicon.**

Run image generation, video generation and local LLMs on the same Mac without letting independent inference processes compete blindly for the GPU. Keep your existing engines, models and settings.

[日本語](README.ja.md) · [Technical guide (日本語)](docs/GUIDE.ja.md) · [Contributing](CONTRIBUTING.md) · [MIT License](LICENSE)

![Recorded queue replay: image generation, text encoding, and a CPU-only control job on the same Mac](docs/assets/queue-demo.gif)

*Actual broker session: a 1024 × 1536, 4-step image render (10.60 s), a separate text encoder (2.27 s), and a CPU sleep control (2.51 s) finished in 12.90 s. The animation replays sampled job states; it is not a live dashboard. [Trace and generation settings](docs/assets/queue-demo.json).*

## Why ai-runtime?

Even with free unified memory, two inference processes can saturate the same GPU or compete for memory bandwidth. Each engine can optimize itself, but it cannot see the execution queue of another engine.

![Independent engines share GPU execution rights, CPU work and local performance records](docs/assets/architecture.svg)

ai-runtime coordinates cooperating processes outside the model:

- **One command to coordinate GPU work.** Existing CLIs share an OS-level execution lock; no model conversion or server is required.
- **Measure every recorded run.** Queue time, run time, exit status, peak RSS, GPU/CPU load, memory pressure and swap growth are available locally.
- **Schedule across engines.** An optional local broker provides priority queues, cancellation and measured-profile-based admission. GPU jobs are serial by default.
- **Go below the process boundary.** An opt-in Rust/C API lets engines release the GPU between completed Metal command buffers so CPU preparation can overlap.

## Quick start

Apple Silicon Mac · Rust (1.89+ declared; tested on 1.96 and 1.99) · Xcode Command Line Tools.

```sh
git clone https://github.com/kikutadev/ai-runtime.git
cd ai-runtime
cargo install --path . --locked
```

Wrap a command you already use. For example, a local image-generation script or a single-turn llama.cpp invocation:

```sh
ai-runtime run --record image-job -- ./generate.sh
ai-runtime run --record llm-job -- llama-cli -m model.gguf \
  -p "Explain unified memory." -n 64 -ngl 99 --single-turn
```

Both commands use the same GPU lease, even when launched from different terminals. The launcher passes through arguments, standard streams and exit status; the model itself is unchanged. The examples assume the corresponding engine and model are already installed.

```sh
ai-runtime status
ai-runtime history
ai-runtime metrics --samples 5 --interval-ms 250
```

### Try the queue without downloading a model

Run the first command, then the second from another terminal before it finishes:

```sh
ai-runtime run --record demo-a -- /bin/sleep 5
ai-runtime run --record demo-b -- /bin/sleep 1
```

The second job waits for the shared lease. Use `--resource cpu` to bypass the GPU lease for CPU-only work, or `--try` to return immediately when it is busy (exit code 75).

## Performance

![Measured Metal and CPU job completion times by command buffer granularity: at 32 dispatches, whole-process lease 205.10 ms, unregulated parallel 126.18 ms, direct stage lease 131.40 ms, cooperative broker 144.08 ms](docs/assets/benchmark.svg)

The benefit is not simply higher GPU utilization: it is overlapping useful CPU work while coordinating GPU command submission.

| Measurement | Result |
| :--- | ---: |
| Stage lock acquire + release, uncontended | **0.708 µs** median |
| Local broker IPC, empty queue query | **52.4 µs** median |
| Idle broker process RSS | **5.77 MiB** |
| Image-generation output, 1024 × 1536, 4 steps | **Byte-identical** PNG, noise and latent |

Measured on an M1 Max with 32 GiB unified memory. The chart shows a 100-trial sweep: five repetitions of each of five modes at four command-buffer sizes (four modes plotted). At 32 dispatches, the direct stage lease took 35.9% less time than the whole-process lease, while unregulated parallel was fastest. [Full measurements](docs/assets/stage-benchmark.json). These are synthetic Metal/CPU jobs, not AI generation speed. The stage lock test used 10,000 iterations. IPC and RSS are separate broker measurements; RSS is not total GPU memory.

Real-engine results include both favorable and unfavorable cases:

| Workload | Comparison | Result |
| :--- | :--- | :--- |
| Native image generation, 1024 × 1536, 4 steps | Existing lease → recorded execution | 10.576 → 10.357 s; outputs identical |
| Mixed text encoding and 1920 × 1088 VAE decode | Unregulated parallel → cooperative | 18.517 → 22.670 s; outputs identical |

Real-engine timings are single observations with uncontrolled external GPU load, not established speedups. Cooperative execution is not always faster than unregulated parallel execution.

Reproduce the Metal benchmark without model weights:

```sh
cargo build --release --locked
mkdir -p target/benchmarks
xcrun swiftc -O -I include benchmarks/stage_probe.swift \
  target/release/libai_runtime.a -o target/benchmarks/stage-probe
python3 benchmarks/stage.py --runtime target/release/ai-runtime \
  --probe target/benchmarks/stage-probe --repeats 5
```

## Keep performance data, not prompts

Recorded foreground execution and broker submissions share a local JSON history. Aggregate results by model/settings label and execution mode to compare successful-run median/P95, wait time, sampled GPU load, peak memory indicators and failures.

A real model-free queue test (600 ms and 150 ms sleep commands) recorded the following values:

| Job | Queue time | Run time |
| :--- | ---: | ---: |
| job-a | 5 ms | 619 ms |
| job-b | 602 ms | 178 ms |

History excludes command arguments, prompts, environment values and engine outputs. Broker stdout/stderr logs are separate and may contain engine output. Nothing is uploaded by the runtime. Retention is manual.

## More control when you need it

| Mode | When to use it |
| :--- | :--- |
| `run --record LABEL -- ...` | Everyday independent inference; no broker required |
| `serve` + `submit` | Multiple clients, priority and cancellation |
| `plan` / `batch --rolling` | Explicit measured workload profiles; up to three GPU jobs |
| `StageGate` / C ABI | Engine developers coordinating completed GPU stages |

Start a broker in one terminal:

```sh
ai-runtime serve
```

Submit and monitor a job from another:

```sh
ai-runtime submit --priority 5 --record example -- /bin/sleep 1
ai-runtime jobs
ai-runtime wait 1
ai-runtime shutdown
```

The broker uses a private Unix domain socket, a kqueue event loop and per-child resource accounting. Native telemetry uses IOKit, Mach and sysctl. The default state directory is `~/.ai-runtime`; all cooperating jobs must use the same directory. Do not remove an active lock file.

For batch policies, Rust/C/Swift integration and additional reproducible benchmarks, see the [technical guide (Japanese)](docs/GUIDE.ja.md) and [specification](docs/SPEC.md).

## Scope

The GPU lock coordinates participating processes; it is not a GPU driver, hardware partition or system-wide throttle. GPU counters are best-effort host-wide statistics, not per-process bandwidth measurements. Detached descendants, forced broker termination and automatic recovery are not fully managed. Long-lived inference servers such as Ollama and llama-server need completion-aware request integration; wrapping their HTTP clients is insufficient.

Single-shot LLM CLIs can use the same foreground path, but LLM generation performance, TTFT and tokens/s have not been qualified. Profile-based concurrency and stage coordination are opt-in; automatic learning is not enabled. Hardware qualification so far is M1 Max / macOS.

## License

[MIT](LICENSE). No model weights are included.
