# ai-runtime

Apple Silicon Mac上で複数のAIを実行します。メモリに収まる処理は同時に実行し、収まらない処理は待機します。終了したら次の処理を開始します。

```sh
cargo build --release --locked
target/release/ai-runtime serve
```

別のターミナルから実行します。

```sh
ai-runtime run --record model-a-512 -- engine-a input.png
ai-runtime run --record model-b-fp16 -- engine-b input.txt
ai-runtime jobs
ai-runtime policy
ai-runtime history --since-hours 24
```

ラベルはモデル・設定・入力規模・実装版を識別します。既存の正常実行履歴からメモリ消費量を引き継ぎます。未知の構成だけは単独で一度実測し、次回以降に利用します。既存ベンチマークの値は次のように指定できます（例の数値は仮定）。

```json
{"memory_budget_mib": 20480, "models": {"model-a-512": 8192, "model-b-fp16": 5120}}
```

`serve --policy FILE.json` で読み込みます。エンジン側の特別な対応は不要です。実行時間、待機時間、実測メモリ、終了結果を記録します。実行時のメモリ圧迫とSwap増加も確認します。メモリ消費量は実測に基づく見積もりであり、OSが強制する上限ではありません。

[利用ガイド](docs/GUIDE.ja.md) · [仕様](docs/SPEC.md) · [English](README.md)
