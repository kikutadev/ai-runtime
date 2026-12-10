# ai-runtime

**Apple Silicon向けのローカルAI実行スケジューラーです。**

画像生成・動画生成・LLMのGPU競合を抑えます。既存のエンジンやモデル、生成設定はそのまま使えます。

[English](README.md) · [技術ガイド](docs/GUIDE.ja.md) · [開発参加](CONTRIBUTING.md) · [MIT License](LICENSE)

![画像生成・テキストエンコード・CPU専用タスクの実測タイムライン](docs/assets/queue-demo.gif)

*実測ジョブの再生。1024×1536・4 stepの画像生成（10.60秒）、テキストエンコード（2.27秒）、CPU専用sleep（2.51秒）が全体で12.90秒で完了しました。[実測データ・生成設定](docs/assets/queue-demo.json)*

## 特徴

![GPU実行権・CPU処理・性能履歴の共通管理](docs/assets/architecture.svg)

- OSのadvisory lockでGPU実行権を共有します。モデル変換は不要です。
- 待機時間、実行時間、終了状態、ピークRSS、GPU/CPU負荷、メモリ圧力、スワップ増加量を記録します。
- 統一されたbrokerは優先度、待ち行列、キャンセル、実測からの自動学習による並列化に対応します。モデルごとの手動登録は不要です。
- Rust/C APIを組み込むと、MetalのGPU処理が完了するごとに実行権を解放し、別のエンジンのCPU処理を重ねられます。

## インストール

Apple Silicon Mac、Rust 1.89以上（1.96/1.99で動作確認済み）、Xcode Command Line Toolsが必要です。

```sh
git clone https://github.com/kikutadev/ai-runtime.git
cd ai-runtime
cargo install --path . --locked
```

## 使い方

物理メモリの75%を総予約上限とし、現在の空きメモリ・未消費予約・Swap・圧力で追加受付を判断します。既存コマンドを `ai-runtime run` 経由で実行します。

```sh
printf '%s\n' '{"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":6,"cache_credit_pct":25}' > policy.json
ai-runtime serve --policy policy.json
```

policyを指定せずに起動する場合はGPU直列モードです。

```sh
ai-runtime run --record image-job -- ./generate.sh
ai-runtime run --record llm-job -- llama-cli -m model.gguf \
  -p "Explain unified memory." -n 64 -ngl 99 --single-turn
```

全ジョブを同一キューで管理します。適応メモリを有効にすると、未知の構成は単独実行で観測し、連続2回の正常観測から予約を学習して2並列の試行対象に自動移行します。その後は実測スループットに応じて1枠ずつ増やし、小さい並列数の方が有利なら戻します。総予算と現在のメモリ余力も確認します。ラベルはモデル・設定・資源規模・間接依存の版を識別します。実行ファイル版が同じなら要求データや出力先が変わっても学習を共有し、固定依存のmetadataは任意で宣言できます。学習状況は `ai-runtime policy` で確認できます。非対話CLIの引数・環境・作業ディレクトリ・実行中の出力・終了状態を維持します。推論エンジンとモデルは別途用意してください。

```sh
ai-runtime status
ai-runtime history
ai-runtime metrics --samples 5 --interval-ms 250
```

### モデルなしで試す

1つ目のコマンドが実行中に、別のターミナルで2つ目を起動してください。

```sh
ai-runtime run --record demo-a -- /bin/sleep 5
ai-runtime run --record demo-b -- /bin/sleep 1
```

2つ目は同じキューで待機します。CPU専用処理には `--resource cpu` を指定します。

## ベンチマーク

Apple M1 Max・32 GiB

![Metal/CPU合成ベンチマーク。32 dispatch時の全完了時間: 全体排他205.10ms、無制御並列126.18ms、直接工程協調131.40ms、協調broker144.08ms](docs/assets/benchmark.svg)

合成Metal/CPU演算、4種類のコマンドバッファ粒度 × 5方式 × 5回（計100試行、4方式を描画）。[全測定データ](docs/assets/stage-benchmark.json)

| 計測項目 | 実測値 |
| :--- | ---: |
| 実行権取得＋解放（競合なし、10,000回） | **0.708 µs**（中央値） |
| broker IPC（空キュー照会） | **52.4 µs**（中央値） |
| 待機中のbrokerプロセスRSS | **5.77 MiB** |

IPC・RSSは別のbroker計測です。RSSはGPUメモリを含む総消費量ではありません。

### 実モデル

| ワークロード | 比較 | 結果 |
| :--- | :--- | :--- |
| 画像生成（1024×1536・4 step） | 従来の排他 → 記録付き実行 | 10.576 → 10.357秒、PNG・noise・latent完全一致 |
| テキストエンコード＋1920×1088 VAEデコード | 無制御並列 → 協調実行 | 18.517 → 22.670秒、出力一致 |

各方式1回、外部GPU負荷の統制なし。

### Metalベンチマークの再現（モデル不要）

```sh
cargo build --release --locked
mkdir -p target/benchmarks
xcrun swiftc -O -I include benchmarks/stage_probe.swift \
  target/release/libai_runtime.a -o target/benchmarks/stage-probe
python3 benchmarks/stage.py --runtime target/release/ai-runtime \
  --probe target/benchmarks/stage-probe --repeats 5
```

## 性能履歴

記録付き実行とbrokerのジョブをローカルJSONに保存します。`history` でモデル・設定のラベルと実行方式別に、成功時の実行時間の中央値・P95、待機時間、GPU使用率、メモリ指標、失敗を比較できます。

| ジョブ | sleep指定 | 待機時間 | 実行時間 |
| :--- | ---: | ---: | ---: |
| job-a | 600 ms | 5 ms | 619 ms |
| job-b | 150 ms | 602 ms | 178 ms |

性能履歴にはプロンプト、コマンド引数、環境変数の値、生成内容を保存しません。brokerの標準出力・標準エラーは別のログに保存します。外部送信はなく、履歴の削除は手動です。

## 実行方式

| モード | 用途 |
| :--- | :--- |
| `run --record LABEL -- ...` | 標準の同期brokerクライアント |
| `submit` | 同じbrokerへの非同期受付 |
| `direct` | 比較研究・対話端末用の明示的な直接実行 |
| `StageGate` / C ABI | GPU工程単位の協調 |

### broker

```sh
ai-runtime serve
```

別のターミナルで実行します。

```sh
ai-runtime submit --priority 5 --record example -- /bin/sleep 1
ai-runtime jobs
ai-runtime wait 1
ai-runtime shutdown
```

Unix domain socket、kqueue、子プロセスごとのリソース計測を使用します。GPU/CPU/メモリ統計はIOKit、Mach、sysctlから取得します。協調ジョブは同じ状態ディレクトリ（標準: `~/.ai-runtime`）を使い、実行中のロックファイルは削除しないでください。

## 対応範囲

- GPU制御はai-runtimeに参加するプロセス間に限ります。GPU統計はホスト全体の観測値です。
- runtime本体はエンジン非依存です。通常CLIと有界常駐workerを管理します。`examples/llama_session.py` は任意の接続例であり、本体の機能・依存ではありません。[実エンジンとの接続検証](docs/assets/resident-llama.json)。重み・バッチ・KVの管理はエンジンの責務です。
- 通常GPUジョブの自動プロファイル学習に対応します。工程協調はエンジン側のopt-inです。常駐workerは既定で排他、明示した適格memory-first classは既存予約条件で同居できます。
- 分離した子孫プロセス、brokerの強制終了、自動復旧の制約は[仕様](docs/SPEC.md)を参照してください。
- 実機検証環境: M1 Max / macOS

## ライセンス

[MIT](LICENSE)。モデルの重みは含みません。
