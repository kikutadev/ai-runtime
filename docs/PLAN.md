# 開発計画

ゴールと現行仕様は [SPEC](SPEC.md)、再現手順は [技術ガイド](GUIDE.ja.md)、採用理由は [ADR](adr/) を参照してください。計画は日程・達成率ではなく、次の検証と通過条件を示します。

## 最優先: 実行基盤の再設計

機能追加より先に、通常の broker を中心に実行状態・受付判断・プロセス監督・観測を整理する。比較用 direct と既存ベンチマークは必要性を確認してから統合・削除し、旧版との二重実装は作らない。実運用の ai-run、Rust/C API、履歴の計測意味は壊さない。

1. **実装済み:** broker の Runtime が状態を所有し、IPCイベントループから要求処理・受付・回収を分離した。子回収がGPU lease解放より先であることを維持する。[ADR 0008](adr/0008-runtime-ownership.md)。
2. **実装済み（受付判断の中核）:** SchedulingJob と ReservationSnapshot でキュー順・通常受付・backfill・解放なしの反実仮想を共通入力から評価する。判定は Job/Recorder を直接参照せず、cache probe は必要時だけ注入する。固定時刻・固定観測による4件の単体試験を追加した。ホストリスク検知、実行ファイル再確認、待機記録は select_next に残す。履歴からの再生と実測による退行確認は未完了。
3. **実装済み:** PolicyConfig と LearningState を分離し、学習は有効profileだけを更新する。AdmissionPolicy は設定・有効profileの読取専用ビュー。CompletionObservation による完了判断を記録・checkpoint保存から分離し、固定時刻による単体試験で設定不変性を検証した。checkpointの形式は維持する。
4. **共通化済み:** broker・direct・batch・rollingで Resource、起動環境、kqueue、シグナル管理と測定済みグループの適格性判定を共有。foregroundの終了・出力契約とbrokerの管理契約は異なるため、モードは維持する。常駐要求と工程境界の新規契約は機能開発として扱う。
5. **検証:** macOSの全95件、Clippy、releaseビルドを通過。異常終了・取消・lease、公平性、checkpoint障害からの復帰を確認。[実GPUでの変更前後比較](assets/refactor-real-gpu.json)は各3回・全12要求・全試行2並列・対応出力完全一致・swap増加なし。全完了中央値1413→1390ms、単一ツリーpeak中央値497→527MiB、Metal帰属peak386.6MiBで同一。初回の旧版に読込等の非統制差があり、速度改善やメモリ退行なしとは断定しない。稼働中の他ジョブがあるため切替は未実施。実行中のbrokerは停止しない。SIGTERM時の実行中・待機中の取消とlease解放の回帰試験を追加した。自動学習の制御試験ではホストGPU割当増加（約865/513 MiB）による予約超過を2回観測したため、模擬エンジンの帰属割当を使う試験に変更した。実GPUの観測と制御試験を混同しない。

### 仕上げ: 実行寿命・観測・容量

**実装・回帰検証済み:** GPU子だけへのlease継承、取消時のPID再利用前のグループ停止、共通回収、要求1MiB/応答8MiBの上限分離、64KiBの履歴読み書き上限、不要なJSON複製の削減。全101件のテスト・Clippy・releaseビルド成功。実GPUの旧新版比較は旧1試行・新2試行で対応する全6出力完全一致、全試行2並列、Metalピーク386.6MiB、swap増加なし。4試行目の開始前に余力3072MiB未満となり中断。性能の退行有無は判定保留。[実測](assets/refactor-lifecycle-gpu.json)。稼働版切替・Pushは未実施。常駐推論や完全な履歴再生に必要な新規プロトコルをリファクタリング名目で追加しない。

## 現在地と優先ロードマップ

| 段階 | 現在地 | 次の通過条件 |
| --- | --- | --- |
| 1. 実モデル基準 | P-Image・Illustriousの工程を反復比較。全画像生成の完全一致試験あり。 | 固定seedのFHD以上の全工程2エンジン、LLM実生成（TTFT、tokens/s）を同一条件で3回以上比較。単独・直列・並列・協調、cold/warm、長短混合を測定。 |
| 2. 協調実行 | Rust/C stage gate、Metal probe、実エンジンのcondition・VAE工程で検証。 | denoise・prefill/decode・完了済みcommand buffer境界で任意接続。最良の単純方式に対し総時間またはP95応答を10%以上改善し他方を悪化させない。長い単独実行の基盤負担は暫定1%以下。 |
| 3. 適応制御 | 実モデル6並列（明示profile）、自動学習・実GPU2並列、CPU制御で3並列への自動拡張・永続化、実GPU18件でrolling学習による上限3。 | 実GPUの自動3並列を達成。3以上のスループット利益、異種混合の性能学習を検証。 |
| 4. 常駐・再利用 | P-Imageで4件の重み共有を3反復検証。通常並列比1.72倍の全完了処理率。 | 対応エンジンのrequest完了・取消・GPU完了境界、重み共有、キャッシュ退避・解放を検証。cold/warm・混合運用で性能とメモリを比較。 |
| 5. 技術的限界 | 4〜8件投入の実測で6並列まで採用。高い同時数が常に有利ではない。 | CPU/GPU/I/O重複、帯域・演算・同期、残り時間推定を計測し、理想offline scheduleとの距離と品質・速度・メモリのPareto境界を示す。 |

暫定目標は比較対象によって変更し、変更理由をADRに残します。外部負荷・温度・エンジン版・入力・主要設定・欠測・失敗率を区別し、実測のない物理限界や性能優位性を主張しません。

## 次の作業

1. **重み共有バッチ・Metal実行境界（再設計後の優先検証）。** 非同期2スロットは待ち472→21msだが全完了1119→1156msで既定化しない。[実測](assets/text-pipeline-gpu.json)。P-Image packed batchを同一バイナリで3組ずつ比較し、4件18トークンの中央値は直列5.560秒、通常並列3.178秒（実2〜3並列）、バッチ1.850秒。36論理出力とwarmup8出力の完全一致、正常メモリ圧力、swap増分なし。GPU区間和中央値1157→288ms、単一ツリー最大値の中央値534→586MiB。負荷・読込条件は非統制。重み論理payloadは1回7.012GiB、4回を1回にすることで21.037GiBを削減する構造（実I/O量ではない）。論理完了数・入力トークン数の報告を実装し、バッチでtokenizerを一度だけロード、総token上限をGPU初期化前に検証。新版の実GPU1件で4要求・18トークンの報告を受理し、全出力一致・swap増分なし。次の通過条件は2/4/8件・長い入力の性能曲線、個別応答遅延、同一モデルを識別できる明示的な受付契約。バッチを作るための不要な待機や、無関係なCLIの暗黙結合は導入しない。[実測](assets/text-batch-gpu.json)。
2. **異種工程の協調と重み再利用。** 同種上限から混合上限を外挿した試験は3件の全完了3.294→10.465秒、LLM最初の可視出力944→9671msと悪化し棄却した（[実測](assets/mixed-auto-admission-gpu.json)、各1回・外部負荷非統制）。単なる同時実行数ではなく初期化・prefill/decode・denoiseの同期境界で制御し、GPU実行とCPU/I/Oを重複させる。重みの常駐・再利用は同一エンジン内から検証する。
3. **自動予約と性能制御。** エンジン帰属のMetal割当・footprint、I/O条件、ホスト圧力を使う既存の制御を維持。自動3並列は実GPUで達成したが、読込0の2並列1.696秒（5組）と3並列2.576秒（1組）は処理率がほぼ同じ。並列数より実効処理率を優先する。実GPUの予約減額と異種混合の反復を確認する。
4. **安定化・OSS整備。** 既存の観測・受付・エンジン実行の責務を分離し、無意味な計測待機や監視プロセスを増やさない。実モデル結果を実測索引へ、採否の理由をADRへ残す。長時間公平性、broker異常終了時の子孫・lease、履歴容量、クリーンビルドを検証する。

## 実測索引

| 対象 | 根拠と制約 |
| --- | --- |
| [実行寿命リファクタリングA/B](assets/refactor-lifecycle-gpu.json) | 旧1・新2試行、全6出力一致、2並列・swap増加なし。余力不足で反復中断、性能判定保留。 |
| [実行基盤リファクタリングA/B](assets/refactor-real-gpu.json) | 旧新版各3回、全12要求の対応出力一致、全試行2並列、swap増加なし。中央値1413→1390ms、単一ツリーpeak497→527MiB。負荷・読込非統制。 |
| [重み共有packed batch](assets/text-batch-gpu.json) | 4件×各3組、直列5.560秒、実2〜3並列3.178秒、バッチ1.850秒。全出力一致。 |
| [非同期2スロット](assets/text-pipeline-gpu.json) | 6件、完全一致、ホスト待ち大幅減、全完了改善なし。既定化しない。 |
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
| src/broker.rs | IPC、kqueue、子プロセスの起動・回収処理 |
| src/broker/runtime.rs | ジョブ・lease・policyの単一所有者、要求処理と実行制御 |
| src/broker/admission.rs | 受付判定、予約の根拠、待機理由、制限付きbackfill候補の選択 |
| src/broker/client.rs | CLI要求構築、同期dispatch、出力転送 |
| src/execution.rs、src/kernel.rs | 共通の実行リソース・起動環境、macOSイベントとシグナル管理 |
| src/planner.rs | 設定、学習状態、読取専用の受付policy、実行計画 |
| src/planner/completion.rs | 完了観測からの学習判断とcheckpointへの反映 |
| src/planner/adaptive.rs | メモリ補正、稼働枠の時間積分、復帰、checkpoint |
| src/planner/automatic.rs | 未知構成の識別と予約・並列度の自動学習 |
| src/history.rs、src/history/ | 実行観測・記録、集計、校正、競合分析 |
| src/storage.rs | 履歴とcheckpointで共有する原子的なJSON永続化 |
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