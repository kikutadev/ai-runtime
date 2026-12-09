# 開発計画

ゴールと現行仕様は [SPEC](SPEC.md)、再現手順は [技術ガイド](GUIDE.ja.md)、採用理由は [ADR](adr/) を参照してください。計画は日程・達成率ではなく、次の検証と通過条件を示します。

## 現在地と優先ロードマップ

| 段階 | 現在地 | 次の通過条件 |
| --- | --- | --- |
| 1. 実モデル基準 | P-Image・Illustriousの工程を反復比較。全画像生成の完全一致試験あり。 | 固定seedのFHD以上の全工程2エンジン、LLM実生成（TTFT、tokens/s）を同一条件で3回以上比較。単独・直列・並列・協調、cold/warm、長短混合を測定。 |
| 2. 協調実行 | Rust/C stage gate、Metal probe、実エンジンのcondition・VAE工程で検証。 | denoise・prefill/decode・完了済みcommand buffer境界で任意接続。最良の単純方式に対し総時間またはP95応答を10%以上改善し他方を悪化させない。長い単独実行の基盤負担は暫定1%以下。 |
| 3. 適応制御 | 実モデル6並列（明示profile）、自動学習・実GPU2並列、CPU制御で3並列への自動拡張と永続化。 | 実GPUで3以上への自動探索の利益、観測費用削減、異種混合の性能学習。 |
| 4. 常駐・再利用 | 先行研究とP-Imageの逐次層ロードを調査済み。 | 対応エンジンのrequest完了・取消・GPU完了境界、重み共有、キャッシュ退避・解放を検証。cold/warm・混合運用で性能とメモリを比較。 |
| 5. 技術的限界 | 4〜8件投入の実測で6並列まで採用。高い同時数が常に有利ではない。 | CPU/GPU/I/O重複、帯域・演算・同期、残り時間推定を計測し、理想offline scheduleとの距離と品質・速度・メモリのPareto境界を示す。 |

暫定目標は比較対象によって変更し、変更理由をADRに残します。外部負荷・温度・エンジン版・入力・主要設定・欠測・失敗率を区別し、実測のない物理限界や性能優位性を主張しません。

## 直近の作業

今回: 監査で見つけた探索待機・全待機ジョブの反復stat・予算超過観測の永続汚染を解消する。通常のrolling受付を妨げず、同種の並列曝露時間と完了した仕事から定常処理率を学習する。メモリ保護は維持。旧新版の同一連続投入で観測待機ゼロ、出力一致、学習と再起動保持を確認し、実GPUは空きがある場合に検証する。

今回: 自動学習の固定2枠を廃止し、開始GPU負荷帯別の直近3組（単独2件以上）から実完了率を比較して拡張・縮退・再探索する。連続補充で計測が成立しない場合に観測境界を作り、安定時はrollingを挟む。空profilesのCPU制御24件対照では2→3並列へ自動拡張・再起動保持、全出力一致、圧力正常・swap増分なし。全完了14.428→14.996秒（3.9%悪化）、探索待機合計1.887秒。初回比較は外部割当増加約18GiBで学習できず除外。単体制御試験では2→3→4→5→4→5→6、4枠の永続化も成功。実GPUは新版でP-Image単独1件の正常観測を保存したが、次の比較に他の投入が混ざり中止。3枠以上の実GPU速度優位性は未確認。次の通過条件は長い実GPU待機列での対照、観測境界の費用を上回る定常処理能力、異種混合の学習。総予算・既存profileは変更しない。[CPU対照](assets/automatic-scale-benchmark.json)、[実GPU観測](assets/automatic-scale-real-gpu.json)。

最優先: 手動登録依存を廃止。空profilesの制御試験で2回の正常単独実行→2並列、既に待つジョブへの反映、再起動保持、スクリプト更新時の再学習を確認。通常brokerのP-Image conditionで手動登録なし、単独2566/2923ms→2件同時3139.5ms、予約1280MiB（観測最大600MiB×2を切り上げ）、出力4件完全一致、圧力正常・swap増分なし。外部負荷非統制、反復不足のため速度優位性は暫定。既存の3手動profileは基準として維持。自動学習の次の通過条件は3以上への実測スループット制御、異種混合の学習、識別子のない過去履歴や間接モデル更新の取り扱い。[実測](assets/automatic-learning-benchmark.json)。

今回: P-ImageのGPU処理をautoreleasepool内に閉じ、CPU画像エンコード前にRuntime・latent・チェックポイントを解放。416×608・1 step Q4 refinementの旧新版各1回で画像・latent完全一致、正常圧力・swap増分なし。新版のVAE終了→CPUエンコード開始footprint155.27→123.08MiB、VAE中の累積ピーク増分11.34MiB、エンコード4.10ms。4MP VAE単独（1664×2432、half8/b4/o64/prefetch0）では293.03→235.88MiB、エンコード28.73ms、正常圧力・swapout増分なし。いずれもVAE終了時のMetal割当は0.75MiB。外部負荷非統制、速度優位性は主張しない。現行250ms watchdogよりCPU終盤が短く、通知は未接続・予約変更なし。長時間の低メモリ工程を優先する。予約解放の有効性を同じ候補・観測・creditで減額だけ除いた仮想受付判定と、解放確認後の残り時間で分析可能にする。[実測](assets/encode-boundary-benchmark.json)。

今回: P-Imageの実画像生成13記録を再分析。6件でVAE中に累積footprintピークが増え、最大増分42.53MiB。残り7件も現在値や独立工程ピークは不明なので、denoise終了のみで予約減額しない。[過去の実測](assets/phase-memory-retrospective.json)。P-Image側に現在footprintとMetal割当の工程境界・完了済みstep/layer観測を実装し、release build成功。ai-runtimeのphase_memory.pyで旧新版の画像/latentハッシュ・工程観測・後続ピークを比較する。新規比較は入力アスペクト比修正後に空き512MiB未満で中止、再試行では第三者投入を検出して除外。追加VAE単独確認も空き348MiBのため開始せず。新規GPUの工程観測値は未取得、実エンジン通知も未接続。次は同一構成の比較完了とFHD以上の反復、VAEからPNGエンコード境界の資源解放を検証する。

今回: 不可逆な低メモリ終盤の通知と完全ツリー観測を組み合わせ、個別予約の減額を実装。CPU mmap 96MiBとsleepの制御試験、予約総予算640MiB・長512→64MiB・短256MiB、各3試行で実並列1→2、全完了中央値2876.919→2029.954ms、後続待機2036→765ms、12件全成功、swapout増分なし。再確保時に追加受付を停止する統合試験と、同一クラスの予約補正が別ジョブの開始時予約超過を隠さない回帰試験を通過。最初の統合試験は並列開始を確認できず、外部圧迫が観測された後に再試験で成功（初回の原因は未確定）。GPUエンジン未接続・既定無効。次はP-Imageのdenoise→VAE境界の残存メモリと後続VAEピークを実測し、エンジンのGPU完了と資源解放を確認した上で接続する。[実測](assets/tail-reservation-benchmark.json)。

今回: brokerのホスト観測をevent loopへ統合。CPU sleep（GPUタグ、実GPU処理なし）6並列を旧版・新版各3回比較し、稼働中スレッド7→1、RSS中央値6944→6768KiB、各ジョブの観測4〜5→14〜15回、36件全成功・swap増分なし。観測した圧力・swapリスクをGPUコホート終了まで保持する。実際の圧迫を発生させず単体テストで一時的リスクと復帰を検証。foregroundは独立観測のまま。外部GPU負荷と他担当の実行が継続しているため実GPUの速度比較は未実施。[実測](assets/shared-host-sampling-benchmark.json)。

今回: broker待機中もGPU使用率が75〜86%になる外部描画負荷を確認。ドライバの直近送信元をmetricsに表示し、Tiler/Rendererの開始時・最大値を履歴に追加。M1 Max実機12サンプルで送信元2種類、Device 65〜74%、観測時間中央値357.5µs。個別GPU時間は取得できず、送信元情報は利用率や原因の確定には使用しない。外部負荷が高いままのため混合性能の再比較や並列設定変更は見送る。次は外部描画負荷が低い条件での混合実測と工程制御。

1. **重い異種推論を優先。** Qwen2.5-0.5B-Instruct Q4_K_MのGPU単独3試行と、1248×1824 VAEとの混合5試行（直列2、並列3）を実施。GPU単独のdecodeは31.0/158.1/156.2 tokens/s、全実行28.033/2.667/2.035秒。ツリー観測最大107MiBに対しホストGPU割当増分最大1104MiB。2試行のツリー不完全観測があり通常クラスの校正条件を満たさない。混合の正常各2試行では全完了中央値35.544→36.765秒、LLM応答34.544→17.046秒、VAE応答32.304→36.765秒、decode97.8→31.6 tokens/s。追加並列試行は26.713秒で全出力一致したがswapoutが12899ページ増加したため最後の直列試行を中止し通常設定を復元。GPU外部負荷非統制（開始時77〜99%程度）、個別原因未確定。通常LLMクラス登録は見送り。CPU限定2試行との出力一致を確認。[実測](assets/llm-completion-benchmark.json)。プロセスツリーとホストGPU割当増分のうち大きい方からオフライン試験予約を提案するよう改善。次は外部負荷帯を揃えた正常な各3反復、GPUメモリのエンジン側観測、工程単位の協調実行を比較する。
2. **動的制御を実測で更新。** P-Imageの適応メモリ実GPU試験は予約1→1024MiB、上限4→1→2まで実証。2並列の実測中央値1962msが基準1315msを超えて3並列を拒否した。前回34件のスイープでは4並列5.920/2.262/2.279秒、5・6件投入は予約不足で4・5並列に制限。既存上限6を維持。開始時キャッシュ常駐率、開始GPU帯、事後I/Oを区別した性能基準の反復を増やす。実行中の時間超過による追加受付停止はCPU制御試験で重複240→0ms、待機9→730ms、全完了1421→1672ms。実GPUで競合軽減が待機増分を上回るか未確認のため既定無効。
3. **工程単位の制御と重み再利用。** 完了済みMetal command buffer境界でのdenoise、LLM prefill/decodeへの任意接続を比較する。Sarathi-Serveのchunked prefill、DistServeのphase別評価を参考にするが、単一Macに複数GPUへの分割をそのまま適用しない。内部batchingや重み共有との比較も行う。
4. **安定化・再現性。** 同種・異種のlive broker比較を共通化し、忙しい開始、試行中に観測した追加投入、出力不一致、メモリリスクでは比較を中止する。時刻の重複から実並列数を算出。今回CPU sleepの異種2件で直列1・並列2を確認済み。broker異常終了時の子孫・lease、同時submit、長時間公平性、ディスク履歴容量、ログ欠測、配布タグのクリーンビルドを継続検証する。不要な常駐監視・資源保持を増やさない。

## 実測索引

| 対象 | 根拠と制約 |
| --- | --- |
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
