# 開発計画

ゴールと現行仕様は [SPEC](SPEC.md)、再現手順は [技術ガイド](GUIDE.ja.md)、採用理由は [ADR](adr/) を参照してください。計画は日程・達成率ではなく、次の検証と通過条件を示します。

## 現在地と優先ロードマップ

| 段階 | 現在地 | 次の通過条件 |
| --- | --- | --- |
| 1. 実モデル基準 | P-Image・Illustriousの工程を反復比較。全画像生成の完全一致試験あり。 | 固定seedのFHD以上の全工程2エンジン、LLM実生成（TTFT、tokens/s）を同一条件で3回以上比較。単独・直列・並列・協調、cold/warm、長短混合を測定。 |
| 2. 協調実行 | Rust/C stage gate、Metal probe、実エンジンのcondition・VAE工程で検証。 | denoise・prefill/decode・完了済みcommand buffer境界で任意接続。最良の単純方式に対し総時間またはP95応答を10%以上改善し他方を悪化させない。長い単独実行の基盤負担は暫定1%以下。 |
| 3. 適応制御 | メモリ優先受付、実モデル6並列、制限付きbackfill、履歴校正、永続的な適応メモリと既知並列構成への復帰。 | 実GPUの復帰条件の反復、外部負荷帯を区別した基準更新、復帰完了後の性能退行検出。未知構成の探索は既知構成の回復と分離し、比較対照と総予算を守る。 |
| 4. 常駐・再利用 | 先行研究とP-Imageの逐次層ロードを調査済み。 | 対応エンジンのrequest完了・取消・GPU完了境界、重み共有、キャッシュ退避・解放を検証。cold/warm・混合運用で性能とメモリを比較。 |
| 5. 技術的限界 | 4〜8件投入の実測で6並列まで採用。高い同時数が常に有利ではない。 | CPU/GPU/I/O重複、帯域・演算・同期、残り時間推定を計測し、理想offline scheduleとの距離と品質・速度・メモリのPareto境界を示す。 |

暫定目標は比較対象によって変更し、変更理由をADRに残します。外部負荷・温度・エンジン版・入力・主要設定・欠測・失敗率を区別し、実測のない物理限界や性能優位性を主張しません。

## 直近の作業

今回: LLMの実生成と高解像度VAEの混合を同一brokerで比較する。小さな公開GGUFで単独時のprompt/decode時間とメモリを測定し、直列・実並列の応答と全完了、出力一致、圧力を比較する。35Bの重みは使用せず、検証モデルは既存の作業を圧迫しない容量に限定する。

前回: 実モデル34件・9試行、3並列の全完了2.203/2.103/2.019秒、4並列5.920/2.262/2.279秒。5・6件投入は予約不足153/412MiBで4・5並列に制限。出力一致、開始終了圧力正常・swap増分なし。常駐率・開始GPU帯・事後I/Oを分離した基準候補の比較条件が不足し、上限6を維持。[実測](assets/context-concurrency-sweep.json)。

今回: 構成ごとのparallel_overrun_msを任意指定し、過去に2以上の同時実行を経験した実行中ジョブが閾値を超え、追加受付が可能な場合はGPUの追加受付を一時停止する。終了後に通常受付を再開し、実行中ジョブの強制終了や永続上限変更は行わない。CPU sleep制御試験の有無各3回・18件で後続との重複中央値240→0ms、後続待機9→730ms、全完了1421→1672ms、全件成功・同一出力・圧力正常・swap増分なし。実GPUでの競合軽減は未証明。前回34件の履歴では暫定4500msを超える並列経験済み6件（うち常駐約82%が4件）を観測したが、受付待ちの存在や遅延原因は別問題であり、実運用には設定しない。次は実GPUの継続到着時に制御有無を比較し、後続待機の増分を上回る競合軽減があるかを判定する。[制御実測](assets/parallel-overrun-benchmark.json)。

今回: モデルファイルを読み込まずにmincoreで常駐率を観測し、開始時記録とbackfill見積に統合。P-Image conditionの8.3GiBの重み2本で256ページを観測（11件、中央値398µs、最大936µs）。常駐0%の単独1件は6.96GiB読み込み・2772ms、約82%の単独3件は読み込み0・中央値1677ms。全11件出力一致。既存の読み込み量別実績の単独3153/3458msと合わせ、試験的にcold見積3500ms・warm判定80%を登録。メモリや通常の受付条件は変更せず、backfillのcold見積が許容窓に収まらない場合だけキャッシュを確認する。長短混合実モデル1試行（3件）で短い要求の待機8ms・応答1888ms、resident判定・見積2418ms、成果物一致、圧力正常・swap/swapout増分なし。排他応答21.278秒・全完了22.278秒であり、既存backfillの全完了短縮を証明したものではない。自然なcoldの反復と比較対照が不足しているため暫定設定。旧I/O計測と条件別基準の根拠は下記実測索引を参照。次は同じ開始時条件でcold/warm混合の反復、開始時常駐率を条件別性能基準に統合、重い画像生成・LLM混合と工程単位の制御を優先する。

1. 実モデルの適応制御を反復する。P-Image conditionの試験ラベルで予約1→1024MiB、上限4→1→2を確認済み。2並列の観測wall中央値1962msが既存1315msの基準を25%以上超え、3並列復帰を3回拒否した。出力10件一致・圧力正常・swap/swapout増分なし。外部GPU負荷非統制。通常クラスは既存上限6を維持しadaptive_memoryを有効化。最新版の通常ai-runでも出力一致・swap増分なし。ただし単独run_ms=13114（開始時GPU36%、ファイルキャッシュ量変化あり）で過去基準を大幅に超えた。原因未確定のためcold/warmと外部負荷の切り分けを優先する。初回のみの実証なので3以上への実GPU復帰と再起動後の実GPU反復は未達。
2. 既存の静的性能曲線の鮮度を評価する。開始時負荷帯や個別遅延を合わせ、同じ並列数の実測性能と小さい組の性能を比較。退行時の縮退、正常時の再評価、測定不足時の保守的な動作を設計・検証する。GPU使用率のみで競合原因を断定しない。
3. 軽量工程のみに偏らないようFHD以上の全画像生成、異種重負荷とLLMの混合を優先。既存CLIを改変せず実測を取得し、協調実行とモデル共有を別に比較。
4. 安定化とOSS整備を並行する。broker異常終了時の子孫・lease、同時submit、長時間公平性、ディスク履歴容量、ログの欠測、配布タグのクリーンビルド・インストールを検証。追加の常駐監視を増やさず、使わないリソースを解放する。

## 実測索引

| 対象 | 根拠と制約 |
| --- | --- |
| [P-Image単独・2並列](assets/condition-broker-benchmark.json) | 同一入力・3反復、実brokerによる比較。 |
| [2〜4並列](assets/condition-concurrency-benchmark.json) | 同種の処理能力と応答、余分な並列枠の効果。 |
| [4〜8件投入](assets/condition-saturation-benchmark.json) | 受付上限と実同時数を区別。5並列採用時の根拠。 |
| [6並列と予約方式](assets/condition-reservation-benchmark.json) | 12件待機列で5→6並列、全完了4.890→3.958秒。予約割引の効果は未証明。 |
| [VAEとcondition混合](assets/mixed-stage-broker-benchmark.json) | 1248×1824固定latentのデコードと短い要求。 |
| [異種テキスト処理](assets/cross-engine-condition-benchmark.json) | P-Image/Illustrious、全完了2.474→1.605秒。個別遅延も記録。 |
| [バックフィル](assets/backfill-mixed-benchmark.json) | 短い要求の待機16085→5ms、排他要求応答約5%増。 |
| [メモリ補正](assets/adaptive-memory-benchmark.json) | CPU確保による制御試験。 |
| [永続化](assets/adaptive-checkpoint-benchmark.json) | CPU確保・再起動9回。 |
| [段階的復帰](assets/adaptive-ramp-benchmark.json) | CPU確保・4並列への復帰3反復、再起動21回。 |
| [実モデルの適応](assets/real-engine-adaptation-benchmark.json) | 実GPUで自動補正・2並列への復帰、基準退行による拡張拒否。 |
| [条件別並列スイープ](assets/context-concurrency-sweep.json) | 実モデル9試行34件。実同時数と性能変動、基準更新見送り。 |
| [実行中の追加受付停止](assets/parallel-overrun-benchmark.json) | CPU sleepによる制御試験。後続の重複・待機の比較。 |
| [実GPUのページ常駐と先行実行](assets/condition-cache-residency-benchmark.json) | 開始時の重み常駐率、11件と混合3件、backfill推定の実証。 |
| [実GPUのI/Oと性能基準](assets/condition-work-benchmark.json) | 15試行27件、読み込み状態別の性能と基準候補。 |
| [I/O・CPU観測](assets/sampled-work-benchmark.json) | CPUのみの9件で読み書き量・CPU時間を検証。実モデルの遅延原因は未確定。 |
| [工程粒度](assets/stage-benchmark.json) | 合成Metal負荷での制御方式・粒度の比較。 |

各実測JSONに比較条件・成果物ハッシュ・記録された指標を保存しています。制御試験はGPU推論ベンチマークではありません。旧計画の時系列記録はGit履歴に残しています。

## コードの入口

| ファイル | 責務 |
| --- | --- |
| src/main.rs | CLIの入口 |
| src/broker.rs | IPC・受付・子プロセスのライフサイクル |
| src/broker/admission.rs | 待機理由の記録、制限付きbackfill候補の選択 |
| src/broker/client.rs | CLI要求構築、同期dispatch、出力転送 |
| src/planner.rs | 予算、競合判定、実行計画 |
| src/planner/adaptive.rs | 観測に基づくメモリ補正と段階的復帰、checkpoint |
| src/history.rs、src/history/ | 実行記録、集計、校正、競合分析 |
| src/cache.rs | ファイルのページ常駐率の上限付き観測 |
| src/telemetry.rs | macOS資源観測 |
| src/lib.rs | GPU lease、協調実行のRust/C API |
| benchmarks/ | 再現可能な比較試験 |
| tests/ | CLI・broker・履歴・stageの回帰試験 |

## 研究資料

- [Metal command buffers](https://developer.apple.com/documentation/metal/mtlcommandbuffer)、[GPU timeline](https://developer.apple.com/documentation/xcode/analyzing-apple-gpu-performance-using-a-visual-timeline)、[GPU counters](https://developer.apple.com/documentation/xcode/analyzing-apple-gpu-performance-using-counter-statistics)
- [Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits)、[Understanding GPU Resource Interference One Level Deeper](https://doi.org/10.1145/3772052.3772270)
- [vllm-metal](https://github.com/vllm-project/vllm-metal)、[Ollama FAQ](https://github.com/ollama/ollama/blob/main/docs/faq.mdx)

内部batchingやpaged KV cacheなど既存エンジンの機能を再発明せず、横断的な受付とエンジン内制御の連携を検証します。設計判断と追加資料はADRを参照してください。
