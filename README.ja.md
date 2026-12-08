# ai-runtime

**Apple Silicon向けのローカルAI実行スケジューラー。**

画像生成、動画生成、LLMを同じMacで動かすとき、別々の推論エンジンがGPUを奪い合う問題を抑える。既存のエンジン・モデル・生成設定はそのまま使える。

[English](README.md) · [技術ガイド](docs/GUIDE.ja.md) · [開発参加](CONTRIBUTING.md) · [MIT License](LICENSE)

![画像生成・テキストエンコード・CPU専用タスクを実行したbrokerの実測タイムライン](docs/assets/queue-demo.gif)

*実際のbrokerセッション。1024×1536・4 stepの画像生成（10.60秒）、別エンジンのテキストエンコード（2.27秒）、CPU専用sleep制御試験（2.51秒）が全体12.90秒で完了。記録したジョブ状態をアニメーションで再生している。[実測トレース・生成設定](docs/assets/queue-demo.json)。*

## なぜ必要なのか

ユニファイドメモリに空きがあっても、複数の推論エンジンが同時にGPUやメモリ帯域を使えば、処理は遅くなる。個別モデルの最適化だけでは、別プロセスの実行状況までは制御できない。

![独立した推論エンジンのGPU実行権・CPU処理・性能履歴を共通管理する構造](docs/assets/architecture.svg)

ai-runtimeはモデルの外側で実行を調整する。

- **既存のCLIを1行で管理。** OSのadvisory lockでGPU実行権を共有。モデル変換や常駐サーバーは不要。
- **記録付き実行で性能を計測。** 待機時間、実行時間、終了状態、ピークRSS、GPU/CPU負荷、メモリ圧力、スワップ増加量を記録。
- **複数エンジンを横断してスケジューリング。** 任意の常駐brokerで優先度、待ち行列、キャンセル、実測プロファイルによる並列化。GPUは標準で1並列。
- **Metalの実行工程まで協調。** Rust/C APIを組み込むと、GPU処理が完了した区間で実行権を解放し、別エンジンのCPU処理を重ねられる。

## インストール

Apple Silicon Mac・Rust（1.89以上を宣言、1.96/1.99で動作検証済み）・Xcode Command Line Tools。

```sh
git clone https://github.com/kikutadev/ai-runtime.git
cd ai-runtime
cargo install --path . --locked
```

使っているコマンドの前に `ai-runtime run` を付ける。たとえば画像生成スクリプトと、llama.cppの単発テキスト生成:

```sh
ai-runtime run --record image-job -- ./generate.sh
ai-runtime run --record llm-job -- llama-cli -m model.gguf \
  -p "Explain unified memory." -n 64 -ngl 99 --single-turn
```

異なるターミナルで起動しても、同じGPU実行権を共有する。引数・標準入出力・終了状態は維持し、モデル自体は変更しない。例の推論エンジンとモデルは別途用意する。

```sh
ai-runtime status
ai-runtime history
ai-runtime metrics --samples 5 --interval-ms 250
```

### モデルなしで試す

1つ目を起動し、完了する前に別ターミナルから2つ目を起動する。

```sh
ai-runtime run --record demo-a -- /bin/sleep 5
ai-runtime run --record demo-b -- /bin/sleep 1
```

2つ目はGPU実行権が空くまで待つ。CPU専用処理は `--resource cpu` で別枠にし、待機せずに終了したい場合は `--try` を使う（競合時の終了コード75）。

## 性能

![Metal/CPU演算の全完了時間とコマンドバッファ粒度。32 dispatchでは全体排他205.10ms、無制御並列126.18ms、直接工程協調131.40ms、協調broker144.08ms](docs/assets/benchmark.svg)

GPU使用率を上げること自体ではなく、GPU実行権を制御しながらCPU処理を重ねることに価値がある。

| 計測項目 | 実測値 |
| :--- | ---: |
| 競合なしの実行権取得＋解放 | **0.708 µs**（中央値） |
| broker IPC・空キュー照会 | **52.4 µs**（中央値） |
| 待機中のbrokerプロセスRSS | **5.77 MiB** |
| 画像生成品質（1024×1536・4 step） | **PNG・noise・latent完全一致** |

Apple M1 Max・32 GiBで測定。グラフは4種類のcommand buffer粒度・5方式を各5回測定した計100試行の結果（4方式を描画）。32 dispatchでは直接の工程協調が全体排他比で35.9%短縮し、無制御並列が最速だった。[全測定データ](docs/assets/stage-benchmark.json)。合成Metal/CPU演算であり、画像生成速度ではない。実行権の取得・解放は10,000回測定。IPC・RSSは別のbroker計測であり、RSSはGPU全体のメモリ消費とは異なる。

実モデルでも検証した。有利・不利なケースの両方を掲載する。

| ワークロード | 比較 | 結果 |
| :--- | :--- | :--- |
| 画像生成（1024×1536・4 step） | 従来の排他 → 記録付き実行 | 10.576 → 10.357秒、出力一致 |
| テキストエンコード＋1920×1088 VAEデコード | 無制御並列 → 協調実行 | 18.517 → 22.670秒、出力一致 |

実モデルの時間は外部GPU負荷を統制していない各1回の観測であり、速度改善の証明ではない。協調方式が無制御並列より速いとは限らない。

モデル不要でMetalベンチを再現する:

```sh
cargo build --release --locked
mkdir -p target/benchmarks
xcrun swiftc -O -I include benchmarks/stage_probe.swift \
  target/release/libai_runtime.a -o target/benchmarks/stage-probe
python3 benchmarks/stage.py --runtime target/release/ai-runtime \
  --probe target/benchmarks/stage-probe --repeats 5
```

## 性能データを蓄積する

記録付き実行とbrokerのジョブを同じ形式のローカルJSONに保存する。モデル・設定を表すラベルと実行方式別に、成功時の実行時間中央値/P95、待機時間、GPU使用率、メモリ指標、失敗を比較できる。

sleep 600ms / 150msを使ったモデル不要の待機試験で、実際に次の値が記録された。

| ジョブ | 待機時間 | 実行時間 |
| :--- | ---: | ---: |
| job-a | 5 ms | 619 ms |
| job-b | 602 ms | 178 ms |

性能履歴にはプロンプト、コマンド引数、環境変数の値、生成内容を保存しない。brokerの標準出力・標準エラーは別のログとして保存され、推論内容を含む場合がある。実行基盤からデータを外部送信することはない。削除は手動。

## 必要に応じて制御を細かくする

| モード | 用途 |
| :--- | :--- |
| `run --record LABEL -- ...` | 独立した推論CLIの日常利用。常駐不要 |
| `serve` + `submit` | 複数クライアント、優先度、キャンセル |
| `plan` / `batch --rolling` | 実測プロファイルによる最大3 GPUジョブの並列化 |
| `StageGate` / C ABI | GPU工程単位で協調するエンジン開発 |

常駐brokerを起動する:

```sh
ai-runtime serve
```

別ターミナルから送信・確認する:

```sh
ai-runtime submit --priority 5 --record example -- /bin/sleep 1
ai-runtime jobs
ai-runtime wait 1
ai-runtime shutdown
```

Unix domain socket、kqueueイベントループ、子プロセス別のリソース計測を使用。GPU/CPU/メモリ統計はIOKit、Mach、sysctlから取得する。標準の状態ディレクトリは `~/.ai-runtime`。すべての協調ジョブで同じディレクトリを使い、実行中のロックファイルを削除しないこと。

プロファイル設定、Rust/C/Swift連携、追加ベンチマークは[技術ガイド](docs/GUIDE.ja.md)と[仕様](docs/SPEC.md)を参照。

## 対応範囲

GPUロックは協調するプロセス間の制御であり、GPUドライバーやハードウェアの分割ではない。GPU統計はホスト全体の観測値で、プロセス別帯域ではない。分離した子孫、brokerの強制終了、自動復旧には制約がある。

LLMの単発CLIは同じ経路で利用できるが、テキスト生成性能やTTFT・tokens/sは未検証。Ollamaやllama-serverのような常駐サーバーにはリクエスト完了境界に対応する連携が必要。HTTPクライアントを包むだけではGPUを制御できない。プロファイル並列化と工程協調は明示的に利用する機能で、自動学習は未導入。実機検証はM1 Max / macOS。

## ライセンス

[MIT](LICENSE)。モデルの重みは含まない。
