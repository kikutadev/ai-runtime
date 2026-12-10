# ai-runtime

Run local AI engines together on Apple Silicon. Jobs that fit in available memory run concurrently; the others wait. Finished jobs free capacity for the next command.

## Build

```sh
cargo build --release --locked
target/release/ai-runtime serve
```

In another terminal:

```sh
ai-runtime run --record model-a-512 -- engine-a input.png
ai-runtime run --record model-b-fp16 -- engine-b input.txt
ai-runtime jobs
ai-runtime policy
ai-runtime history --since-hours 24
```

Use a stable label for model, settings, input size and implementation version. Existing successful measurements are read from local history. An unknown workload runs alone once; its observed memory is available for subsequent requests. A model's own benchmark can supply its expected memory explicitly:

```json
{"memory_budget_mib": 20480, "models": {"model-a-512": 8192, "model-b-fp16": 5120}}
```

Start with `serve --policy FILE.json` to use this table. Values above are illustrative. No engine integration, model registration service, training, allocation negotiation or automatic concurrency search is needed. The runtime starts existing commands and records their duration, queue time and actual memory observations.

The configured memory ceiling and live host capacity are checked together; memory pressure and new swapouts stop additional GPU launches. Measurements are estimates, not an enforced OS allocation limit. GPU contention can slow simultaneous jobs; compare actual outcomes.

See [specification](docs/SPEC.md), [Japanese guide](docs/GUIDE.ja.md), and [contributing](CONTRIBUTING.md). [Measured three-engine comparison](docs/assets/simple-fit-real-models.json). Previous scheduler results are preserved in Git history.

[日本語](README.ja.md) · [MIT](LICENSE)
