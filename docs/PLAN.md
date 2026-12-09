# 開発計画

ゴールと現行仕様は [SPEC](SPEC.md)、再現手順は [技術ガイド](GUIDE.ja.md)、採用理由は [ADR](adr/) を参照してください。計画は日程・達成率ではなく、次の検証と通過条件を示します。

## 全体再設計（最優先）

[ADR 0011](adr/0011-request-oriented-inference.md) を今後の設計基準とする。前回予算拡大後のGPU実行12件はすべて最大1並列、待機unknown_class 398秒、behind_head 100秒。プロセス数や受付条件の小調整を主作業から外す。論理要求の完了時間・応答時間・メモリ・品質を評価軸にし、同一モデルの重みと実行器を再利用、異種モデルは実行工程とメモリ寿命を協調する。opaque CLIは既存単一brokerのまま。最初の実装はP-Imageの独立要求manifest、packed条件生成、共通checkpoint/runtime、個別画像・latent出力と完了境界。実GPUで単独実行の集合と比較する。その後、常駐workerの要求単位受付・終了/取消・idle回収、実メモリ予算と工程境界を統合し、LLM長短混合・異種全工程で検証する。機能を追加するだけでなく、検証で不要と判明した重複経路を除去する。速度・メモリの効果がない方式は採用しない。

## 実行基盤の整理と公開準備

通常のrun/submitは単一brokerに統合済み。旧独立batch/rolling、offline DP、dispatch別名、未実証の終盤予約減額・固定時間超過停止を削除し、設定・学習・実行・観測・永続化の所有権を分離した。完了結果の最小化、履歴の逐次JSON出力、foregroundの単一監視ループ、子へのlease継承統一も実装済み。採用理由は[ADR 0008](adr/0008-runtime-ownership.md)・[ADR 0009](adr/0009-single-broker.md)、詳細な変更と比較はGit履歴・下記実測索引を参照する。

- 旧新版で966件の履歴（全期間/1時間/24時間）および現用checkpoint・policy応答の一致を確認。履歴CLI最大RSS中央値は44.4→24.0→11.0 MiB（履歴件数は各回で若干異なる）。記録付きdirectの監視スレッド2→1、同じ1.3秒のCPUコマンドでhost sample 3、child sample 6。
- 実GPU P-Image条件生成の旧新版各3回・全12要求の出力一致、2並列、swap/swapout増加なし。wall中央値1359→1355ms、Metalピーク386.6 MiB不変。外部負荷非統制につき高速化は主張しない。
- revision 9a83afdの常駐broker切替を正常shutdown・launchctl起動・ai-runの成功履歴で確認済み。Rust 97件、Python 14件、Clippy・releaseビルド成功。

**整理・配備完了:** 比較ベンチのCLI・メモリ判定・成果物ハッシュを共有し、packed出力を1 MiB以下のチャンクで範囲ハッシュ化する。欠測swapカウンターは正常観測とみなさない。64 MiBの合成成果物を比較しSHA-256一致、Pythonプロセス最大RSS 64,716,800→18,726,912 bytes（単一試行）。Python16件、Clippy、fmt、各比較CLIのhelp確認成功。Rust本体は前回97件の回帰試験を通った9a83afdをそのまま本番稼働し、ai-runの成功履歴で再確認。再生成可能なdebug/package/benchmarks/tmpとPython cacheを削除し、targetは3,653,820→209,392 KiB（3.28 GiB削減）。releaseバイナリ・ライブラリ、文書レビュー記録、実運用履歴979件と学習状態、実測資料は維持。GPU推論中のため今回の実GPU再比較は実施しない。現行基盤の構造整理を完了し、以降はロードマップの技術開発と実測で発見した課題に集中する。

## 実運用の受付改善（最優先）

直近1時間のGPU受付15件は最大1並列、成功11件の待機中央値514秒。待機理由累計はunknown_class 2700秒、behind_head 1622秒、swap増加764秒。固定6912MiBの総予算と、出力ファイルの存在によって変わり得る識別、5秒経過した先頭へのbackfill禁止を改善する。物理メモリに応じた総予約上限と、現在のheadroomに対する未消費予約の照合を併用し、既存学習は予算拡大だけで捨てない。明示出力パスは識別から除外し、入力・実行ファイルの変更は引き続き区別する。実測時間窓内・同一優先度・先頭ごとの追越回数上限を満たす短いbackfillは待機年齢だけで拒否しない。未知構成の同時起動、異種モデルの無根拠な性能外挿は採用しない。工程協調は既存の明示stage gateが必要。**実装・本番反映済み:** 総予約上限6912→24576MiB（32GiBの75%）、現在headroom照合の観測credit 25%、出力指定の識別除外、年齢によるbackfill一律拒否を廃止。既存checkpointのautomatic46・実効profile11を完全一致で保持。過去のunfunded成功51記録を同じ2倍・128MiB丸めで再計算し、47記録（47識別子）が新上限以内、3記録は依然超過、1記録は欠測。新規profileや並列実行の保証ではなく、今後の正常観測による学習対象。合成予約4GiB×2では旧予算が拒否し、現行はheadroom10,000MiBで許可、4,000MiBで拒否。Rust98件の全回帰と追加1件、Python16件、Clippy・release成功。実GPU P-Image条件生成旧新版各3試行、12出力一致、全試行2並列、swap/swapout増分なし。wall中央値19,144→20,829ms、Metalピーク386.6MiB同等。外部GPU負荷・キャッシュ非統制、旧新版とも枠内のため速度優位や大容量混合の改善は未証明。[実測](assets/host-ceiling-gpu.json)。revision b895e3aの正常shutdown後の起動、ai-run成功履歴、policyと配備バイナリ一致を確認。共通入口の運用もGPU使用中という理由だけで検証を見送らずbrokerに受付判断を任せる方針に更新。[ADR 0010](adr/0010-host-ceiling-and-queue.md)。残るのは実用の重い混合構成の反復、明示出力指定のない位置引数・wrapperの識別改善、エンジン帰属報告と工程協調、常駐重み共有。

## 帰属観測による早期学習と構成識別

本番b895e3a以降のGPU受付5件（成功4、失敗1）は待機ほぼ0、すべて単独。新しいQwen4実験ラベルはホスト差分しか得られず、構成ごとの正常観測が不足している。直接子の完全なengine_and_tree観測が得られる構成に限り、正常単独1件から2倍予約で最大2枠の試行を許し、速度拡張は既存反復条件を維持する。ホスト差分のみは従来2件。位置引数の入出力を推測する代わりに、呼出側が非機密ラベルと明示した入力ファイル一覧で識別する契約を追加する（未指定時は従来のmetadata推定）。既存学習を維持し、指定ファイルが欠測なら自動並列化しない。完了条件: 全回帰、実GPUで同一未知構成3件の受付比較（単独学習数・出力・待機・全完了・圧力）、本番切替と学習状態確認。未知同時起動・無根拠な混合性能の外挿は行わない。 実装94c7145はRust101件、Python16件、Clippy、fmt、releaseを通過。実運用checkpointの自動49件・実効11件の完全一致、実CLIで出力先変更時の同一識別、入力変更時の再識別、入力欠測時の自動学習停止を確認。実GPU P-Image条件生成の対照を本番ai-run経由で実施（各1回・3要求）。旧版の学習イベントはobserving→parallel_trial_ready、新版は初回attributed_trial_ready。全6出力の対応ハッシュ一致、swap/swapout増分なし。実並列数は両者1、全完了6.933→4.912秒、開始時headroom5920→3179MiB・GPU使用率80→0%で外部条件非統制。並列化・速度優位は未実証。[実測](assets/attributed-discovery-ab.json)。既存ジョブ完了後に正常shutdown・launchctl起動、94c7145の成功履歴を確認。稼働中policyは24576MiB・automatic51・実効11・checkpointエラーなし。実装・配備完了、異種混合の性能制御と未対応エンジンの帰属観測は継続課題。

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
| [ホスト由来予算A/B](assets/host-ceiling-gpu.json) | 実GPU旧新版各3回・全12出力一致、2並列、swap増加なし。wall中央値19,144→20,829ms、外部負荷・キャッシュ非統制。 |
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