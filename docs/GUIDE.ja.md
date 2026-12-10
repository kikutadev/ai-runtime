# 利用ガイド

## 実行

`ai-runtime serve` を起動し、`ai-runtime run --record LABEL -- COMMAND` を実行します。複数のクライアントから同時に投入できます。ラベルはモデル・設定・入力規模・実装版ごとに安定した名前を使い、要求データや出力先は含めません。

既存の実行履歴は自動的に読み取ります。既知のベンチマーク値があれば、`serve --policy FILE.json` に次のような表を渡します。

```json
{"models":{"model-a-512":8192,"model-b-fp16":5120}}
```

数値は例で、MiB単位です。既定のメモリ上限を変更したい場合のみ `memory_budget_mib` を設定します。

`ai-runtime policy` はメモリ上限とラベル別の既知値、`jobs` は実行・待機状況、`history --since-hours 24` は実測の集計、`metrics` は現在のホスト観測を表示します。詳しい判断・制約は [仕様](SPEC.md) を参照してください。

## 実モデル比較

`benchmarks/workloads.py` は既存の測定値を持つ2〜8種類の実行コマンドを、同条件で直列と並列に投入し、完了時間・実行重複・メモリ・出力hashを記録します。外部GPU負荷は統制されません。結果が同じでなければ停止します。

manifestの各要素は label, memory_mib, argv, cwd, env（任意）, artifacts を含みます。argvとartifacts内の `{output}` は試行固有の出力prefixに置換されます。入力と重みは既存のものを使用し、出力は一時ディレクトリに生成・確認後削除します。値はモデルの既存実測から取ってください。隔離brokerの比較は共通GPU lockを持つ外側の実行を通します。

```sh
ai-runtime run --record real-model-comparison -- python3 benchmarks/workloads.py \
  --runtime target/release/ai-runtime --manifest workload.json \
  --output result.json --repeats 2
```

実際の推論エンジンの結果がない段階では、制御テストを性能改善の証拠にしません。現行方式の[実測結果](assets/simple-fit-real-models.json)を参照してください。旧設計の実測はGit履歴に保存されています。
