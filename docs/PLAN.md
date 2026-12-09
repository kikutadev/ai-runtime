# 開発計画

ゴールと現行仕様は [SPEC](SPEC.md)、再現手順は [技術ガイド](GUIDE.ja.md)、採用理由は [ADR](adr/) を参照してください。計画は日程・達成率ではなく、次の検証と通過条件を示します。

## 現在地と優先ロードマップ

| 段階 | 現在地 | 次の通過条件 |
| --- | --- | --- |
| 1. 実モデル基準 | P-Image・Illustriousの工程を反復比較。全画像生成の完全一致試験あり。 | 固定seedのFHD以上の全工程2エンジン、LLM実生成（TTFT、tokens/s）を同一条件で3回以上比較。単独・直列・並列・協調、cold/warm、長短混合を測定。 |
| 2. 協調実行 | Rust/C stage gate、Metal probe、実エンジンのcondition・VAE工程で検証。 | denoise・prefill/decode・完了済みcommand buffer境界で任意接続。最良の単純方式に対し総時間またはP95応答を10%以上改善し他方を悪化させない。長い単独実行の基盤負担は暫定1%以下。 |
| 3. 適応制御 | 実モデル6並列（明示profile）、自動学習・実GPU2並列、CPU制御で3並列への自動拡張・永続化、実GPU18件でrolling学習による上限3。 | 実GPUの自動3並列を達成。3以上のスループット利益、異種混合の性能学習を検証。 |
| 4. 常駐・再利用 | 先行研究とP-Imageの逐次層ロードを調査済み。 | 対応エンジンのrequest完了・取消・GPU完了境界、重み共有、キャッシュ退避・解放を検証。cold/warm・混合運用で性能とメモリを比較。 |
| 5. 技術的限界 | 4〜8件投入の実測で6並列まで採用。高い同時数が常に有利ではない。 | CPU/GPU/I/O重複、帯域・演算・同期、残り時間推定を計測し、理想offline scheduleとの距離と品質・速度・メモリのPareto境界を示す。 |

暫定目標は比較対象によって変更し、変更理由をADRに残します。外部負荷・温度・エンジン版・入力・主要設定・欠測・失敗率を区別し、実測のない物理限界や性能優位性を主張しません。

## 次の作業

今回の優先: P-Imageの実テキストエンコーダーでGPU完了待ちを重みロードと重複させる。既存の層ごとのスレッド生成・同期方式に対し、同一Metalキューの依存順序を維持した最大2 command bufferの非同期経路を試す。固定入力の出力完全一致、GPU/CPU待機時間、物理footprint・Metal割当、全完了時間の反復比較で採否を判断する。優位性がなければ既定化しない。

今回: Qwen2.5-0.5B Q4_K_M ChatML（100入力トークン、128生成）とP-Image condition 2件。LLM単独2件から予約2176MiBを自動学習、25/25層GPU offload確認。3件直列6.171秒、旧版の2並列3.294秒、試験版の3並列10.465秒、全件成功・出力一致・swap増分なし。LLM最初の可視出力944→9671ms、decode 195.0→203.2t/s。各方式1回、外部負荷非統制。同種上限から混合上限を外挿する変更を棄却して従来の受付に戻す。履歴を実行識別子で分離し、混合2〜8件を個別I/O条件・開始負荷帯・runtime revisionで集計する。次の通過条件は同じ混合構成の反復と、初期化・prefill/decode・同期境界の切り分け。 [実測](assets/mixed-auto-admission-gpu.json)。

今回: P-Image conditionの実GPU8件でエンジン帰属を確認。Metal割当高水位386.38MiB（436観測）が全件一致。正常単独2件から予約1024MiBを自動学習、以降3組の実2並列・全出力一致・swap増分なし。最初の単独29.53秒（読込7.03GiB）、後半の2並列2.90秒（読込0）。I/O条件を混ぜた速度比較は不適切。従来のホスト増分との分離を実証したが、予約減額の効果は未実証。性能観測を既存の読込4帯とGPU負荷5帯に分離し、欠測による上限変更を禁止。正常帰属単独3回で過大予約を減額し、予算不足の固定状態から再資格化する制御を単体試験で確認。[実測](assets/attributed-allocation-gpu.json)。

1. **自動並列制御の実効性能。** 旧方式の観測待機を削除し、rolling中の稼働枠の積分・実行時間から処理率を推定する。P-Imageの18件で出力一致・swap増分なし・実2並列、上限2→3。追加要求は最後の終了後に開始したが、外部描画負荷とCPUテストは非統制。今回のI/O分離版では実GPU15件が成功し、自動上限2→3、実3並列を確認。読込0の2並列5組の中央値1.696秒、3並列1組2.576秒（1件で約1.55MiB読込）。3並列の速度利益は未確認。総予算は維持し、同条件の長い待機列で比較する。予算超過の未確定観測を破棄し、待機列の反復ファイルstatも削除した。
2. **異種混合と観測の精度。** ホストGPU割当変化はプロセス別の確定値ではない。LLMと画像の混合で各工程のメモリ、応答・完了率を検証し、外部負荷・モデルキャッシュを区別する。GPU実行中にCPU制御試験を行うと自動学習の試験が外部割当に影響されるため、対照試験を分離する。
3. **工程連携と重み再利用。** denoise/prefill/decodeの完了境界を利用し、短いCPUエンコードのための通知は追加しない。実エンジンの工程別予約解放と共有重みの効果を確認する。既存エンジンの内部batchingを再発明しない。
4. **安定化と整理。** 実行パス、受付、学習、履歴の責務を分離し、追加の監視・無意味な待機を増やさない。broker異常終了時の子孫・lease、長時間公平性、履歴容量、欠測、クリーンビルドを検証する。

## 実測索引

| 対象 | 根拠と制約 |
| --- | --- |
| [異種混合の受付試験](assets/mixed-auto-admission-gpu.json) | 実LLM+画像工程3件、3並列の全完了悪化につき変更棄却。 |
| [I/O分離後の自動探索](assets/contextual-auto-scaling-gpu.json) | 15件、実2→3並列、全出力一致、swap増分なし。3枠の速度利益は未確認。 |
| [エンジン帰属の実GPU検証](assets/attributed-allocation-gpu.json) | 8件、単独学習→実2並列、割当高水位・I/O差・出力一致。 |
| [メモリ観測の帰属](assets/allocation-attribution-retrospective.json) | 正常単独45記録、異なる観測指標の差を確認。 |
| [連続実行からの学習](assets/rolling-scale-real-gpu.json) | P-Image 18件、実2並列、上限2→3、計測待機なし。速度対照なし。 |
| [自動並列度探索](assets/automatic-scale-benchmark.json) | CPU対照、2→3枠、再起動保持。初期探索の全完了時間は悪化。 |
| [実GPUの探索観測](assets/automatic-scale-real-gpu.json) | 正常単独1件、外部投入で比較中止。 |
| [自動学習](assets/automatic-learning-benchmark.json) | 手動profileなしの実GPU4件、学習から2並列へ。 |
| [バックフィル候補選択](assets/backfill-selection-benchmark.json) | CPU制御試験。応答と全完了のトレードオフ。 |
| [CPUエンコード前のGPU解放](assets/encode-boundary-benchmark.json) | 実GPUの同一出力比較、4MP VAE単独の終盤時間。 |
| [実画像生成の工程ピーク再分析](assets/phase-memory-retrospective.json) | 13記録、累積ピークが増えた6件。独立工程ピークは未校正。 |
| [終盤の予約再配分](assets/tail-reservation-benchmark.json) | CPU制御試験、予約内での実並列・応答時間。 |
| [ホスト観測の共有化](assets/shared-host-sampling-benchmark.json) | 6並列CPU制御試験、監視スレッド削減と観測回数。 |
| [LLMの実生成と工程計測](assets/llm-completion-benchmark.json) | CPU限定2回、GPU単独3回、VAE混合5回。全出力一致、追加並列試行でswapout増加のため採用見送り。 |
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
| src/planner/adaptive.rs | メモリ補正、稼働枠の時間積分、復帰、checkpoint |
| src/planner/automatic.rs | 未知構成の識別と予約・並列度の自動学習 |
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
