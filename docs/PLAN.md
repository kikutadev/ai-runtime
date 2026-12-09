# 開発計画

ゴールと現行仕様は [SPEC](SPEC.md)、再現手順は [技術ガイド](GUIDE.ja.md)、採用理由は [ADR](adr/) を参照してください。計画は日程・達成率ではなく、次の検証と通過条件を示します。

## 最優先: 実行基盤の簡素化

通常のrun/submitを単一brokerに統一し、実運用で必要な自動学習・メモリ制御・履歴・GPU lease・エンジン協調を残す。旧実験のためだけに製品の第二のスケジューラや互換エイリアスを維持しない。利用箇所を確認し、独立batch/rolling・offline DP・dispatch別名を削除し、directの監督を単一子向けに縮小する。実運用791件に非ゼロの使用記録がなくCPU制御試験のみの終盤予約減額・固定時間超過による受付停止も削除する。現用policyのcache_timing、backfill、明示profile、自動学習は実際に使われるため維持する。旧実験の再現は当時のGit revisionに委ね、現行ガイド・README・テストと揃える。既存の実測資料は削除しない。完了条件は通常のrun/submit・direct・適応制御の回帰試験、Clippy、release build、実装行数と利用箇所の差分確認、可能なら実GPU出力比較。

**完了:** Rustソース（単体テスト含む）10,274→9,387行、887行削減。旧専用ベンチ5本を削除。全90件の回帰試験、Clippy、release build成功。実運用policyとcheckpointのコピーでautomatic 29件・実効profile 11件が復元され、学習内容を変えずCPU runの出力・historyを確認。実GPUは別のLLMジョブ稼働と余力不足のため再比較なし。後続版に統合済み。[ADR 0009](adr/0009-single-broker.md)。

以前の状態所有権、受付入力、設定と学習状態、完了観測、lease寿命、容量制限の整理は [ADR 0008](adr/0008-runtime-ownership.md) とGit履歴を参照。旧版との性能比較は下記実測索引に残す。

### 常駐時の負担と稼働版への反映

**実装・検証・インストール済み:** 受付・観測の走査対象を未完了ジョブに限定し、合計256件の保持枠内で完了結果を別管理する。起動時にargv・環境・cwdを解放し、実測グループ比較の一時割当を削減。257件の受付・完了履歴追い出し試験を含むRust 91件、Python 14件、Clippy、release build成功。現用policy/checkpointのコピーで自動学習29件・実効profile11件の復元、runとhistory、revisionを確認。revision f8b562bをインストールし、バイナリSHA-256一致を確認。旧brokerの未完了ジョブの終了後に正常shutdown・launchctl起動を実施。ai-runの成功履歴でf8b562bの稼働を確認。実GPU比較は他ジョブ稼働中につき未実施。

### 状態・IPC・統計の再整理

JSONのサイズ上限をシリアライズ中にも適用し、checkpointの学習データを借用して保存する。オンライン学習と履歴分析の中央値・安定性・読み込み帯の定義、CLIの待機・取消・出力ループを共通化した。Rust全93件と追加の待機上限試験1件、Python14件、Clippy、release build成功。現用checkpointの内容と941件の履歴集計JSONは旧新版で完全一致。revision 97b7960の配備先ハッシュ一致を確認。Qwen4実行完了後に正常shutdown・launchctl起動を実施。ai-runの成功履歴で97b7960の本番稼働、自動学習29件・実効profile11件の復元、配備先バイナリの一致を確認。今回の実GPU再比較は未実施。

### 受付・学習・履歴の統合

**実装・本番反映済み:** 起動時の設定profile全複製を廃止し、適応で変更したものと自動発見分のみ別所有。head/backfillの候補判定とmeasured/memory_firstのグループ照合を共通化。候補クラス列は最大8件のstack領域。履歴は型付き集計値からinsightsを直接作成し、待機上位5件のみ保持、全出力文字列の一括確保を廃止。実運用953件・330グループの全期間と1/24時間集計JSON、checkpointとpolicy応答が旧新版で完全一致（automatic 31、実効profile 11、設定profile補正0件）。同一履歴コピー、stdout破棄、交互順各3回の履歴CLI最大RSS bytes: 旧46481408/46596096/46612480、新25182208/25083904/25149440。中央値44.4→24.0 MiB（46.0%減）。wall秒: 旧0.08/0.13/0.19、新0.10/0.06/0.07。負荷非統制につき速度の一般化はしない。Rust 96件・Python 14件、Clippy、release成功。正常shutdown後にff857afを配備しai-run成功履歴で本番revisionを照合。新規GPUベンチは未実施。

### 実効状態の最小化と履歴出力の逐次化

**実装・本番反映済み:** 学習profileは予約・並列上限と自動発見分のsolo baselineだけ保持。明示設定のキャッシュ情報・時間推定は借用する。完了ジョブはJobRowのみ保持し、Recorder・子プロセス・起動入力・取消状態・waiterの領域を解放。履歴グループは一件ずつJSON出力して解放する。期間指定の旧記録との重複と破損件数を正確に扱うため、全件の読み込みは維持し、ファイル時刻による省略や追加インデックスは採用しない。実運用957件・333グループの全期間/1時間/24時間の集計、checkpoint、policy応答が旧新版で一致（automatic 33、実効profile 11）。同一履歴・交互各5回の最大RSS bytes: 旧25214976/25182208/25182208/25280512/25165824、新11517952/11419648/11583488/11517952/11534336。中央値24.0→11.0 MiB（54.3%減）、wall中央値は両者40ms。Rust 96件・Python 14件、Clippy、release成功。実GPU P-Image条件生成の旧新版各3回・全12要求の出力一致、全試行2並列、swap/swapout増加なし。wall中央値1359→1355ms、Metalピーク386.6 MiB不変。外部負荷非統制につき推論高速化は主張しない。[実測](assets/refactor-compact-state-gpu.json)。正常shutdown後に6558e69の本番稼働をai-run成功履歴で確認、自動学習34件（比較ベンチの観測追加）・実効profile11件復元。

### 実行基盤リファクタリングの完了条件

**実装・検証・配備済み／常駐broker切替未完了:** foreground観測を既存kqueue監督ループへ統合し、専用telemetry thread・Record全複製・終了時joinを廃止。監督付きGPU子へのlease継承をspawn_inheritingに統一し、記録なしの親SIGKILL後も子のleaseを保護する。受付中のクラス更新は変更時のみ割当、起動時のprofile照会を共通化、CLI wait/runの終了コードとJSON出力、エンコード容量の上限を整理。現行仕様と公開パッケージの内容を照合。Rust 97件・Python 14件、Clippy、release成功。966件・341グループの履歴（全期間/1時間/24時間）とcheckpoint・policy応答完全一致（automatic 34、実効profile 11）。記録付きCPUコマンド（1.3秒）で監視スレッド2→1、host sample 3、child sample 6は一致。前回の実GPU比較に加えて今回の再比較は画像生成ジョブ稼働中のため実施せず。revision 9a83afdの配備先バイナリ一致とdirectの実行履歴を確認済み。brokerは実行中1件・待機3件のため正常shutdownを拒否し旧版6558e69のまま。全ジョブ終了後に正常shutdown・launchctl kickstart・ai-runのrevision照合が必要。構造整理の実装範囲はここで閉じ、必要な判定・観測を残す。常駐モデル、異種GPU工程、KV cache等はロードマップの新機能として扱う。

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
| [状態・出力の最小化A/B](assets/refactor-compact-state-gpu.json) | 旧新版各3試行、全12出力一致、2並列、swap/swapout増加なし。wall中央値1359→1355ms、Metalピーク同等。 |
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
| [終盤の予約再配分](assets/tail-reservation-benchmark.json) | 旧実験（CPU制御試験のみ）。現行実装から削除。 |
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
| [実行中の追加受付停止](assets/parallel-overrun-benchmark.json) | 旧実験（CPU sleep制御試験のみ）。現行実装から削除。 |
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
| src/broker/client.rs | CLI要求構築、同期run、出力転送 |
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