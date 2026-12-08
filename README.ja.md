# ai-runtime — 日本語ガイド

**A resource-aware execution broker for local AI on Apple Silicon.**

Apple Silicon 上で、独立した画像生成・LLM・音声・その他の推論エンジンを協調実行し、品質を変えずにマシン全体の処理効率と応答性を最大化する OSS を目指す。

モデルの実装や生成 UI を置き換えず、既存 CLI・サーバーと協調する。まず macOS / arm64、Rust、ローカル単一ホストを対象とする。

## Status

初期プロトタイプ。macOS の GPU ジョブ排他、CPU ジョブの並行実行、比較ベンチマーク、macOS ネイティブの負荷観測、foreground supervisor、実測プロファイルによるバッチ計画を実装済み。終了イベントによる空きスロット再利用とメモリ圧力に基づく並列化抑制も実装済み。常駐 broker、ローカル IPC、優先度付きキュー、ジョブ別ログ、キャンセル、プロファイル付き受付制御も初期実装済み。エンジン側 Rust/C ABI の stage gate も初期実装済み。foreground / broker の共通実行履歴、待機時間・成功時の性能・メモリ統計の集計を実装済み。オンライン性能学習・公開リリースは未実装。初回公開候補 v0.0。

- [製品コンセプト・仕様](docs/SPEC.md)
- [開発計画と検証条件](docs/PLAN.md)
- [設計判断: 独立した実行基盤](docs/adr/0001-independent-execution-broker.md)

ライセンス: MIT（初回公開候補）。

## Quick start (macOS)

Rust 1.89+ を宣言（実測確認は 1.96 と 1.99）。実行するコマンドの引数を変更せずに渡す。

```sh
cargo build --release --locked
target/release/ai-runtime run -- /usr/bin/true
target/release/ai-runtime run --resource cpu -- /bin/sleep 1
target/release/ai-runtime status
target/release/ai-runtime metrics --samples 5 --interval-ms 250
target/release/ai-runtime run --supervise -- /usr/bin/true
target/release/ai-runtime run --try -- /usr/bin/true
```

GPU ジョブは同じ状態ディレクトリの利用者間で排他になる。待機しない場合は `--try`（競合時の終了コード 75）。`status` はこの基盤のロック状態であり、実 GPU の使用率ではない。デフォルトは GPU、CPU 指定は排他対象外。状態ディレクトリは `$HOME/.ai-runtime`（`AI_RUNTIME_STATE_DIR` で変更可能）。実行中のロックファイルを削除・置換しないこと。

デフォルトの exec 方式はコマンドが継承 FD を維持することが前提。FD を閉じるエンジンには `--supervise` を使うと直接の子プロセスが終了するまで親が実行権を保持する。独立したバックグラウンドサービス・子孫プロセスの完全な監督には未対応。基盤外からの GPU 利用は制御しない。

`metrics` は GPU 使用率・ドライバーのメモリ統計・CPU tick 差分・物理メモリ容量・メモリ圧力・swap を JSON Lines で出力する。未取得は null。GPU の統計は OS バージョンによって変わり得る I/O Registry の値であり、GPU 帯域・プロセス別 GPU 時間ではない。最初の CPU サンプルと tick が進まないサンプルは null。

## Benchmark

```sh
python3 benchmarks/compare.py --runtime target/release/ai-runtime
```

標準の sleep ワークロードはスケジューリング動作の確認用で、AI 推論の速度検証ではない。実エンジンで比較するには、`--workload` で次の形式の JSON を渡す。

```json
[
  {"resource":"gpu","argv":["/usr/bin/true"]},
  {"resource":"cpu","argv":["/bin/sleep","0.1"]}
]
```

コマンドは反復・並行実行に対応し、成果物の出力先が衝突しないものを指定すること。測定用の独立した状態ディレクトリを使うため、他のジョブが動作していない環境で測定する。標準出力の JSON には各試行の時間・終了コードを含むが、コマンドや出力内容は含まない。品質検証は別途必要。

### Metal synthetic benchmark

```sh
mkdir -p target/benchmarks
xcrun swiftc -O benchmarks/metal_probe.swift -o target/benchmarks/metal-probe
python3 benchmarks/compare.py --runtime target/release/ai-runtime --metal-probe target/benchmarks/metal-probe --repeats 5
```

実際の Metal compute kernel を用いる。2種類の演算負荷（64 MiB の入力と出力、各64 dispatch、FMA 1回/64回）について、直列、無制御並列、exec lease、supervisor lease を比較する。各ジョブはウォームアップ後の GPU command buffer 時間と出力のサンプル検証結果を記録する。コマンド全体の時間には起動、初期化、パイプライン構築、バッファ確保も含まれる。GPU の時間区間は他ジョブと重なる場合があり、その合計を実 GPU 占有時間とみなさない。モデル推論の性能・品質や物理的メモリ帯域の測定ではない。外部 GPU 負荷が低く安定した環境で反復すること。

### Profile-guided batch planning (experimental)

`plan` は実行せず JSON のスケジュールを返す。`batch` は計画に従って直接の子プロセスを起動する。例:

```json
{
  "memory_budget_mib": 1024,
  "profiles": {
    "example": {"solo_ms": 100, "peak_mib": 256}
  },
  "groups": [
    {"classes": ["example", "example"], "wall_ms": 140}
  ],
  "jobs": [
    {"id": "a", "class": "example", "argv": ["/usr/bin/true"]},
    {"id": "b", "class": "example", "argv": ["/usr/bin/true"]}
  ]
}
```

```sh
target/release/ai-runtime plan manifest.json
target/release/ai-runtime batch manifest.json
target/release/ai-runtime batch --rolling manifest.json
```

例のプロファイル数値は説明用であり測定結果ではない。実際には同一環境の単独・同時実行の wall time とピークメモリ推定を使用する。独立して同時実行できるジョブだけを渡すこと。1〜20 ジョブ、1〜3 同時実行。未知の組み合わせは直列。標準の batch は各 wave の終了後に次の wave を開始する。--rolling は終了イベントごとに、計測済みの許容グループ、申告メモリ予算、現在のメモリ圧力から追加投入を選択する。正常圧力を確認できない場合は並列追加を抑える。予算は利用者の申告値による判定で、OS のメモリ制限ではない。計画は実測時間の合計を最小化するが、真の最短実行を保証しない。

Metal の計測プロファイルを作成して別の6ジョブで比較する例:

```sh
python3 benchmarks/matrix.py --runtime target/release/ai-runtime \
  --probe target/benchmarks/metal-probe --repeats 5
```

3種の kernel について単独・2並列・3並列の全19組を測定し、直列、全並列、固定ペア・固定トリプル、プロファイル誘導方式、rolling 方式を比較する。予算の数値はバッファサイズからの推定であり、実際のピーク RSS や GPU メモリとは異なる。外部 GPU 負荷の影響を受けるため、試行の分布と各試行前後の telemetry を確認する。GPU 使用率は自ジョブと外部ジョブを分離できない。

長短ジョブの空きスロット再利用だけを切り分ける制御試験（GPU 推論ではない）:

```sh
python3 benchmarks/rolling_control.py --runtime target/release/ai-runtime --repeats 5
```

## Local broker (experimental)

別の端末からジョブを送信できる。serve はフォアグラウンドで動作する。

```sh
target/release/ai-runtime serve
# Another terminal:
target/release/ai-runtime submit --priority 5 -- /bin/sleep 1
target/release/ai-runtime jobs
target/release/ai-runtime job 1
target/release/ai-runtime wait 1
target/release/ai-runtime shutdown
```

`submit` の返す ID は現在の broker セッション内で有効。標準出力・標準エラーは個別ログに保存され、job / wait がパスと終了状態を返す。cancel ID で待機中または実行中のジョブを取り消せる。stdin は閉じられ、環境変数は serve 側から継承する。対話コマンドには従来の run を使う。

GPU はデフォルトで1並列。計測済みプロファイルを利用するには、上記マニフェストから jobs を除いた JSON を用意する。

```sh
target/release/ai-runtime serve --policy profile.json
# Another terminal:
target/release/ai-runtime submit --class example -- /usr/bin/true
```

計測に基づいて最大3 GPU ジョブを並行実行する。CPU は別枠で最大2件。メモリ圧力が正常でない場合は並列追加を抑制する。利用者の指定する GPU クラス・メモリ予算は推定値で、ハードウェアの隔離を保証しない。ローカルソケットは同一利用者専用。ジョブ履歴はプロセス内、ログは状態ディレクトリ内に残る。自動再起動・ログ容量管理・強制終了後の復旧は未対応。

IPC・常駐 RSS・ジョブ実行時間の比較:

```sh
python3 benchmarks/broker.py --runtime target/release/ai-runtime --repeats 5
python3 benchmarks/broker.py --runtime target/release/ai-runtime --probe target/benchmarks/metal-probe --repeats 5
```

前者は sleep による制御試験、後者は実 Metal カーネルによる試験。AI 推論性能ではない。

## Cooperative GPU stages (experimental)

対応する推論エンジンは、GPU を使う区間だけ共有 lease を取得できる。Rust の依存先はこのリポジトリの library crate、C/C++/Swift は `include/ai_runtime.h` と `libai_runtime.a` を利用する。

```rust
use ai_runtime::StageGate;

let mut gate = StageGate::from_env()?;
// CPU preparation outside the gate.
{
    let _stage = gate.as_mut().map(StageGate::enter).transpose()?;
    // Submit Metal work and WAIT for completion here.
}
// CPU postprocessing outside the gate.
```

上のコードは接続例（Metal処理は省略）。実際の Metal 実装例は [stage_probe.swift](benchmarks/stage_probe.swift) を参照。エンジン自身が GPU 完了を確認してから guard を解放する。gate は GPU 同期を代行しない。同じ state directory を使う。

対応済みエンジンは `run --resource cooperative -- ENGINE ...` または `submit --resource cooperative -- ENGINE ...` で起動する。起動側が `AI_RUNTIME_COOPERATIVE=1` を設定する。エンジンは `StageGate::from_env()` で無効時に通常動作を維持する。通常 GPU run / submit / batch は全プロセス lease のマーカーを設定し、StageGate::open / from_env は二重取得を拒否する。マーカーは誤設定防止用で、OSによる所有権証明ではない。手動で環境を削除・上書きした場合や別のロックを直接開く場合は保護されない。協調プロセスは CPU と共通の2枠、通常の GPU ジョブと同じ lease で競合する。全ての GPU 投入箇所をエンジン側で保護する必要がある。メモリの予約・厳密な優先度・強制プリエンプトは未実装。

再現ベンチマーク:

```sh
cargo build --release --locked
mkdir -p target/benchmarks
xcrun swiftc -O -I include benchmarks/stage_probe.swift target/release/libai_runtime.a -o target/benchmarks/stage-probe
python3 benchmarks/stage.py --runtime target/release/ai-runtime --probe target/benchmarks/stage-probe --repeats 5
```

2プロセスが依存関係のある Metal 演算と固定量の CPU 処理を行い、コマンドバッファあたりの dispatch 数1/4/16/32を比較する。生成AI推論ではない。各試行の wall time、GPU時間区間、lease待ち時間、CPUチェックサム、数値検証、macOS のプロセス peak RSS、Metal allocated size（終了時点の値）を出力する。RSS を GPU のピークやシステム全体のピークと解釈しない。

### Real engine qualification

既存の同期型 Metal エンジンでは、GPU command buffer のエンコード後、commit 直前に guard を取得し、waitUntilCompleted の後に解放する。例えば、Rust のエンジンに `Option<Mutex<StageGate>>` を保持させ、初期化時に `StageGate::from_env()?.map(Mutex::new)` を使う。全ての GPU 投入経路（初期化・診断・リカバリを含む）を監査する。次のコードは既存 submit 内の例（実際の Metal オブジェクトはエンジン側のもの）。

```rust
let mut gate = self.stage_gate.as_ref()
    .map(|g| g.lock().map_err(|_| std::io::Error::other("stage mutex poisoned")))
    .transpose()?;
let _guard = gate.as_mut().map(|g| g.enter()).transpose()?;
command_buffer.commit();
command_buffer.wait_until_completed();
// Check completion status and propagate failures; guard drops here.
```

非同期 engine では GPU 完了イベントまで guard を保持する設計が必要であり、この例をそのまま適用してはならない。並列時も同じ設定・seed・入力・出力形式を固定して比較する。

`benchmarks/engine.py` は実エンジンの任意の CLI を比較する。ローカルで用意する JSON の形式:

```json
{
  "jobs": [
    {"id":"job-a","argv":["engine","generate","fixed-input","--output","{output}"],"suffix":".png"}
  ]
}
```

```sh
python3 benchmarks/engine.py --runtime target/release/ai-runtime --manifest workload.json --repeats 3
```

argv は利用する実エンジンに合わせる（上記は形式例）。各コマンドは一意の指定出力を作成し、反復・並列実行できること。協調モードは engine が opt-in API に対応していることが必須。直接直列、直接並列、全プロセス lease、協調 CLI の各方式を比較し、macOS time -l の peak RSS と peak memory footprint、全完了時間（ハッシュ計算込み）、出力サイズ・SHA-256、各試行の前後の telemetry を JSON に記録する。出力が非決定的なエンジンには別の品質指標が必要。1方式1回の測定では一致性を検証できない。出力画像・コマンド・モデルパスは結果 JSON に含めず、検証用出力は試行終了時に削除する。異なる試行間の外部負荷や熱は別途統制する。

## Recorded foreground execution

For everyday use with independent, non-daemonizing GPU commands, use:

```sh
ai-runtime run --record model-profile -- ENGINE ARGS...
ai-runtime history
```

The label is a caller-defined non-sensitive workload class (ASCII letters, digits, dot, underscore, hyphen; 1–96 characters). Include the settings/revision in the label when they materially affect cost. The command retains original argv, environment, working directory, stdin/stdout/stderr and exit status. Recorded run uses the foreground supervisor; GPU commands share the existing advisory lease. The broker also records submitted jobs automatically. CPU and explicitly cooperative modes may also be recorded. Keep normal generation settings unchanged.

The private state directory contains one JSON file per run under `history/`. The record contains queue/run time, exit status/signal, process peak RSS via Darwin RUSAGE_CHILDREN (foreground) or per-child wait4 (broker), host telemetry before queuing and aggregated at approximately 1-second intervals while executing, and timestamps. GPU/CPU telemetry is system-wide and not attributable to one engine. No argv, prompt, environment values or engine output are recorded. Files are atomically replaced when queued, started, every 10 seconds during execution and on completion. Interrupted records may remain queued/running; these are not successful runs and are not automatically retried. `history` groups by label, resource and execution source, reports success/failure/cancelled/busy/unfinished counts, median/P95 queue and run time of completed records and successful-only run time, sampled GPU utilization and resource maxima, pressure events, and maximum sampled swap growth. New unfinished records distinguish whether the launcher with the recorded PID and creation time is still alive, gone, or unknown. This does not prove the engine is running; older records lack process identity. No automatic retry. No automatic deletion or upload; retention is currently manual. A failed final write warns without changing the actual child exit status.

Recorded GPU runs retain a lease in the supervisor and pass its descriptor to the child. If the supervisor is killed, an engine retaining that descriptor can protect its remaining GPU work. A child closing inherited descriptors or spawning independent descendants can defeat that protection; no crash recovery of those processes is claimed. Do not use the whole-process GPU mode for a long-lived server, nested GPU launcher, or client whose asynchronous remote GPU work can outlive it. Direct GPU benchmark baselines remain available with the original `run` or by invoking the engine directly.

Broker submissions use the same history format:
```sh
ai-runtime submit --record model-profile -- ENGINE ARGS...
ai-runtime history
```
The label defaults to a valid class name, otherwise `unclassified`. This last group is not a comparable workload. History is independent of the broker's in-memory queue and survives shutdown. A submission that cannot create its initial record is rejected; later recording errors are warned without changing engine exit status. Broker stdout/stderr are separate private job logs and may contain sensitive engine output. History aggregation is observational and does not enable parallelism automatically. The foreground supervisor uses kqueue with a one-second recovery wakeup while a child is active; it also records handled signals atomically to avoid relying on notifications alone.


### テキスト生成（LLM）

独立した単発生成CLIは画像生成と同じ実行権・履歴を使う。例えば llama.cpp とローカル GGUF がある場合:

```sh
ai-runtime run --record llm-gguf-example -- llama-cli -m model.gguf -p "Explain unified memory." -n 64 -ngl 99
```

MLX-LM の単発生成も同様にラップできる。これらは接続例であり LLM の実測性能は未検証。Ollama や llama-server の常駐 API はサーバー側のリクエスト完了境界に対応する必要がある。TTFT、decode tokens/s、KV cache の常駐量はまだ計測していない。
