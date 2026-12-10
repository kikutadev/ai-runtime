# 開発計画

ゴールと現行仕様は [SPEC](SPEC.md)、再現手順は [技術ガイド](GUIDE.ja.md)、採用理由は [ADR](adr/) を参照してください。計画は日程・達成率ではなく、次の検証と通過条件を示します。

## 要求・常駐管理の実装経緯

[ADR 0011](adr/0011-request-oriented-inference.md) に基づく実装経緯。現行の責務境界と完成条件は [ADR 0012](adr/0012-engine-boundary.md) および下記の完成条件を優先する。前回予算拡大後のGPU実行12件はすべて最大1並列、待機unknown_class 398秒、behind_head 100秒。プロセス数や受付条件の小調整を主作業から外す。論理要求の完了時間・応答時間・メモリ・品質を評価軸にし、同一モデルの重みと実行器を再利用、異種モデルは実行工程とメモリ寿命を協調する。opaque CLIは既存単一brokerのまま。最初の実装はP-Imageの独立要求manifest、packed条件生成、共通checkpoint/runtime、個別画像・latent出力と完了境界。実GPUで単独実行の集合と比較する。その後、常駐workerの要求単位受付・終了/取消・idle回収、実メモリ予算と工程境界を統合し、LLM長短混合・異種全工程で検証する。機能を追加するだけでなく、検証で不要と判明した重複経路を除去する。速度・メモリの効果がない方式は採用しない。

**第1段階の実装・実測:** P-Image 5a4ebe2は独立画像要求1〜8件のmanifest、総1024 token、packed条件生成、共通Metal runtime・mapped checkpoint、同一denoise/VAE/出力経路を実装。単独生成はVAE前のcheckpoint解放を維持する。c4acb81は直接子の原子的な要求進捗報告を既存watchdogで読み、部分失敗・取消でも公開済み要求を区別し、履歴に応答分布を集計。Rust102件、Python16件、P-Image Rust58件（21件の実モデル等の任意テストは未実行）、Clippy、release成功。初回の旧独立2件対新共有2件は20.078→14.877秒。[初回実測](assets/request-render-ab.json)。最終版同一binaryの416×608・1step refinement×2、直列・2並列・共有各3組、全18画像・latentの対応hash一致・正常圧力・swap/swapout増分なし。[反復実測](assets/request-render-repeated.json)。wall中央値18.391/12.995/15.075秒、初回出力9.368/12.972/9.385秒、単一process最大footprint中央値1001/1265/1006MiB、processピーク合計1999/2263/1006MiB（同時ピークではない）、全ホストGPU割当観測最大の中央値3832/5142/3862MiB（外部割当を含む）。共有は直列より18%短縮、最速の2並列に対しては16%遅いが初回出力とメモリに利点。外部GPU負荷・cache非統制。共有を常に選ばない。c4acb81の本番正常shutdown・launchctl再起動・成功履歴確認、既存自動64・実効11件の引継ぎ、checkpointエラーなし。 本番の実GPUで2要求とも正常完了（14.314秒）、次の比較では第2要求の非有限latentを意図的に拒否（9.391秒）し、第1要求のPNG/latent完全一致、2件中1完了の部分結果と失敗履歴を確認。[本番受入](assets/request-render-production.json)。当時の残項目はFHD全工程の検証、個別取消、異種協調、エンジン側の再利用拡張。モデル内部の最適化は現在のruntime完成条件から除外。


**第2段階: bounded resident session.** 既存brokerのJobを唯一のlease/process-group所有者とし、明示session-openで最初のJSON要求と固定最大件数・idle期限を受け付ける。常駐中は未知の排他GPU構成とし、通常の自動profile学習から除外（idleを含む実行時間を推論速度に混ぜない）。session-sendは前の完了を確認してから次の一件を原子的なprivate mailboxへ渡す。完了報告は既存request_progress契約を再利用。session-close・idle期限・他GPU要求の到着は、未完了の要求を壊さず境界で終了を指示する。終了指示に応じないidle workerは既存cancel/reapで回収する。現段階は逐次会話/対話要求用、独立jobの暗黙結合や複数pending queueを増設しない。直接子workerの異常終了、個別要求完了、待ち仕事による回収、broker停止時のlease維持を試験。P-Imageの同一render経路で実workerを実装し、Qwenの既存HTTP serverとの接続は独立した評価とする。既存GPU仕事を中断しない。実機検証なしに常駐による速度優位は主張しない。

実装済み: 同一workerで逐次要求を受け付け、終了指示・期限・競合GPU要求・不正報告を既存brokerのwatchdog/reapに統合。常駐中は保守的な排他lease。合成制御4試験（再利用/競合、idle/close/失敗/取消、broker異常終了後lease回収、worker終了後の子孫回収）成功。P-Image実GPU 416×608・1step refinementの2要求で同一PID、応答10.219/8.569秒、競合要求のqueue143ms、worker exit後の受付、追加1要求のidle期限で終了（worker 11.497秒）、3組の画像・latent完全一致、正常圧力・swap/swapout増分なし。Metalピーク879.7MiB、全ホストGPU割当before/resident/afterは競合2680/3075/2674MiB、idle2674/3075/2674MiB（外部割当含む）。各1回であり速度向上・物理メモリの内訳は断定しない。[実測](assets/resident-render.json)。常駐はtokenizer・mapped core・実行器の再利用であり、GPU重み層キャッシュやLLM KV共有は未接続。 本番f9a1cffの正常再起動、既存automatic72・実効profile12を引継ぎ、checkpointエラーなし。新CLI session-open/sendによる本番実GPU2要求、応答10.728/9.563秒、実行20.358秒、初期待機22ms、容量到達で正常終了、対応画像・latent完全一致。[本番受入](assets/resident-production.json)。最終全回帰Rust106件、Python16件、P-Image58件（任意21件未実行）、Clippy/fmt/release成功。

**第3段階: LLMセッション実接続。** 既存session-open/send/closeと要求進捗の契約を使い、llama-serverの実行グループを既存GPU leaseの寿命に従わせる。workerはprivate UNIX socketのみで接続、入力は呼出側のJSONファイル、SSE応答は呼出側のprivate部分ファイルへ逐次記録し、正常完了時のみ最終出力へ確定。brokerに会話内容を保存しない。実Qwen4のsystem prompt・全履歴・tool schema・実tool結果を保持したwarm/cold比較、実測cache_n/prompt_n/TTFT、競合GPU時の回収・終了・残留なしを検証する。モデル内部のKVアルゴリズムは既存エンジンに任せ、汎用HTTPサーバーの二重管理を作らない。単独セッションの実機結果なしに異種同時実行を有効にしない。

実装・実GPU比較: llama-server専用UNIX socket、caller-owned NDJSONストリーム、出力確定・deadline・group寿命、要求単位waitを既存broker接続へ統合。実Qwen4-35B-A3B Q4_K_M + Q4_0 MTP7、16K context、960MiB Expert bank、実AGENTS/6 tool schemas/実資料/実tool結果、4要求の同一worker。初回7268 token、server起動11.274秒、初回要求から最初の可視出力31.978秒。warm toolはcache7308/prompt64、tool結果warm/coldはcache7468/0、実prefill65/7533、TTFT1.025/18.709秒、受付→可視1.183/18.904秒、要求完了1.861/19.525秒、内容・reasoning・finish一致。4件の事実/引数正解、tool-onlyの厳密条件は不合格（モデルの既知問題をadapterは改変しない）。競合受付後504msでserver/worker終了を経て次job開始、正常圧力・swap/swapout増分なし。外側broker観測の全ツリー最大sampled sum 2725584768 bytes、最大lifetime 2690767496 bytes、完全235観測。サーバー単体のMetal割当や物理内訳とは区別する。各1回、既存KV機構の統合確認であり新規高速化アルゴリズムではない。[実測](assets/resident-llama.json)。初回比較はf9a1cff上のadapterで、追加のsession-wait・期限検証は別途回帰試験。 Rust106件の全回帰＋要求wait追加1件、Python19件、Clippy/fmt/release成功。最終revision 514759cの分離broker・模擬UNIX HTTP serverでsession-open/wait/send/wait・2出力確定・容量終了・socket回収を結合確認。実行ファイルとLLM adapterは本番配置済み。既存の128K Qwen検証と後続jobを中断しないため、稼働brokerはf9a1cffのまま（再起動未実施、最終版の実GPU再測定・本番受入未完了）。

## 実行基盤の整理と公開準備

通常のrun/submitは単一brokerに統合済み。旧独立batch/rolling、offline DP、dispatch別名、未実証の終盤予約減額・固定時間超過停止を削除し、設定・学習・実行・観測・永続化の所有権を分離した。完了結果の最小化、履歴の逐次JSON出力、foregroundの単一監視ループ、子へのlease継承統一も実装済み。採用理由は[ADR 0008](adr/0008-runtime-ownership.md)・[ADR 0009](adr/0009-single-broker.md)、詳細な変更と比較はGit履歴・下記実測索引を参照する。

- 旧新版で966件の履歴（全期間/1時間/24時間）および現用checkpoint・policy応答の一致を確認。履歴CLI最大RSS中央値は44.4→24.0→11.0 MiB（履歴件数は各回で若干異なる）。記録付きdirectの監視スレッド2→1、同じ1.3秒のCPUコマンドでhost sample 3、child sample 6。
- 実GPU P-Image条件生成の旧新版各3回・全12要求の出力一致、2並列、swap/swapout増加なし。wall中央値1359→1355ms、Metalピーク386.6 MiB不変。外部負荷非統制につき高速化は主張しない。
- revision 9a83afdの常駐broker切替を正常shutdown・launchctl起動・ai-runの成功履歴で確認済み。Rust 97件、Python 14件、Clippy・releaseビルド成功。

**整理・配備完了:** 比較ベンチのCLI・メモリ判定・成果物ハッシュを共有し、packed出力を1 MiB以下のチャンクで範囲ハッシュ化する。欠測swapカウンターは正常観測とみなさない。64 MiBの合成成果物を比較しSHA-256一致、Pythonプロセス最大RSS 64,716,800→18,726,912 bytes（単一試行）。Python16件、Clippy、fmt、各比較CLIのhelp確認成功。Rust本体は前回97件の回帰試験を通った9a83afdをそのまま本番稼働し、ai-runの成功履歴で再確認。再生成可能なdebug/package/benchmarks/tmpとPython cacheを削除し、targetは3,653,820→209,392 KiB（3.28 GiB削減）。releaseバイナリ・ライブラリ、文書レビュー記録、実運用履歴979件と学習状態、実測資料は維持。GPU推論中のため今回の実GPU再比較は実施しない。現行基盤の構造整理を完了し、以降はロードマップの技術開発と実測で発見した課題に集中する。

## 過去の受付改善（完了）

直近1時間のGPU受付15件は最大1並列、成功11件の待機中央値514秒。待機理由累計はunknown_class 2700秒、behind_head 1622秒、swap増加764秒。固定6912MiBの総予算と、出力ファイルの存在によって変わり得る識別、5秒経過した先頭へのbackfill禁止を改善する。物理メモリに応じた総予約上限と、現在のheadroomに対する未消費予約の照合を併用し、既存学習は予算拡大だけで捨てない。明示出力パスは識別から除外し、入力・実行ファイルの変更は引き続き区別する。実測時間窓内・同一優先度・先頭ごとの追越回数上限を満たす短いbackfillは待機年齢だけで拒否しない。未知構成の同時起動、異種モデルの無根拠な性能外挿は採用しない。工程協調は既存の明示stage gateが必要。**実装・本番反映済み:** 総予約上限6912→24576MiB（32GiBの75%）、現在headroom照合の観測credit 25%、出力指定の識別除外、年齢によるbackfill一律拒否を廃止。既存checkpointのautomatic46・実効profile11を完全一致で保持。過去のunfunded成功51記録を同じ2倍・128MiB丸めで再計算し、47記録（47識別子）が新上限以内、3記録は依然超過、1記録は欠測。新規profileや並列実行の保証ではなく、今後の正常観測による学習対象。合成予約4GiB×2では旧予算が拒否し、現行はheadroom10,000MiBで許可、4,000MiBで拒否。Rust98件の全回帰と追加1件、Python16件、Clippy・release成功。実GPU P-Image条件生成旧新版各3試行、12出力一致、全試行2並列、swap/swapout増分なし。wall中央値19,144→20,829ms、Metalピーク386.6MiB同等。外部GPU負荷・キャッシュ非統制、旧新版とも枠内のため速度優位や大容量混合の改善は未証明。[実測](assets/host-ceiling-gpu.json)。revision b895e3aの正常shutdown後の起動、ai-run成功履歴、policyと配備バイナリ一致を確認。共通入口の運用もGPU使用中という理由だけで検証を見送らずbrokerに受付判断を任せる方針に更新。[ADR 0010](adr/0010-host-ceiling-and-queue.md)。残るのは実用の重い混合構成の反復、明示出力指定のない位置引数・wrapperの識別改善、エンジン帰属報告と工程協調、常駐重み共有。

## 過去の帰属観測・構成識別改善（完了）

本番b895e3a以降のGPU受付5件（成功4、失敗1）は待機ほぼ0、すべて単独。新しいQwen4実験ラベルはホスト差分しか得られず、構成ごとの正常観測が不足している。直接子の完全なengine_and_tree観測が得られる構成に限り、正常単独1件から2倍予約で最大2枠の試行を許し、速度拡張は既存反復条件を維持する。ホスト差分のみは従来2件。位置引数の入出力を推測する代わりに、呼出側が非機密ラベルと明示した入力ファイル一覧で識別する契約を追加する（未指定時は従来のmetadata推定）。既存学習を維持し、指定ファイルが欠測なら自動並列化しない。完了条件: 全回帰、実GPUで同一未知構成3件の受付比較（単独学習数・出力・待機・全完了・圧力）、本番切替と学習状態確認。未知同時起動・無根拠な混合性能の外挿は行わない。 実装94c7145はRust101件、Python16件、Clippy、fmt、releaseを通過。実運用checkpointの自動49件・実効11件の完全一致、実CLIで出力先変更時の同一識別、入力変更時の再識別、入力欠測時の自動学習停止を確認。実GPU P-Image条件生成の対照を本番ai-run経由で実施（各1回・3要求）。旧版の学習イベントはobserving→parallel_trial_ready、新版は初回attributed_trial_ready。全6出力の対応ハッシュ一致、swap/swapout増分なし。実並列数は両者1、全完了6.933→4.912秒、開始時headroom5920→3179MiB・GPU使用率80→0%で外部条件非統制。並列化・速度優位は未実証。[実測](assets/attributed-discovery-ab.json)。既存ジョブ完了後に正常shutdown・launchctl起動、94c7145の成功履歴を確認。稼働中policyは24576MiB・automatic51・実効11・checkpointエラーなし。実装・配備完了、異種混合の性能制御と未対応エンジンの帰属観測は継続課題。

## ai-runtimeの完成条件（責務を明確化）

[ADR 0012](adr/0012-engine-boundary.md) を境界の正本とする。モデル内部の最適化は各エンジンの担当であり、ai-runtimeの未完了項目に数えない。既存のP-Image/Qwen結果は統合受入の証跡であり、runtimeによるカーネル高速化ではない。

| 優先 | runtimeの担当 | 通過条件 |
| --- | --- | --- |
| 1 | 通常CLI、要求完了、常駐寿命 | 実行・取消・回収、失敗時部分完了、同一lease、実GPUで入出力一致。既存実装を維持。 |
| 2 | 明示された常駐の最大資源予約 | 既存memory-first profileの明示選択を使用。未知常駐は排他。既知常駐は全寿命で予約を保持し、独立jobが実際に受付できれば常駐を継続、受付できない待機があれば要求境界で回収。通常jobの速度学習にidleを混ぜない。全回帰・実GPU同居/終了検証。 |
| 3 | 汎用工程境界の資源交渉 | エンジンの同期済み境界、実際の解放と追加需要を契約化。未報告・未対応時は全寿命予約。メモリ解放の推測、モデル固有tensor/KV操作は行わない。 |
| 4 | ホスト全体の最適化 | 同一設定の異種実モデル比較、全完了・queue-inclusive応答・正常メモリ・品質・cancel/回収。実測なしに並列度増加を成功としない。 |

現在の参照アダプターを examples に移し、runtime配布物・必須依存と分離する。既存モデルのレイヤー共有、KVアルゴリズム、ツール品質、量子化、カーネルは対象外。各エンジンの変更なしに利用できる通常CLIの契約は維持する。

実装済み: 参照adapterと固有テスト・仕様をexamplesへ分離しRust配布対象から除外。常駐classの既存予約を用いた同居・待機残存時のdrain・通常タイミング学習除外を実装。実GPU P-Image 416×608・1step refinementの常駐2要求、予約2048MiB、条件生成1024MiB、合計3072MiB。最初の要求完了後に独立条件生成を待機9ms・実行2300msで受付しpeak GPU children=2、同じworkerで第2要求を完了。常駐の応答11.328/9.023秒、Metalピーク879.7MiB。次の2048MiB予約の要求は合計4096MiBで予算拒否しworker終了後に開始、待機193ms（memory_budget 185ms）。画像・latent一致、正常圧力・swap増分なし。[実測](assets/qualified-resident.json)。idle residentとGPU推論の同居検証であり、2エンジンの演算同時実行・高速化・工程単位の動的予約は未検証。試験中に旧brokerと新版CLI間の通常waitのnull fieldでCLIが先に終了する問題を確認（broker側jobは正常完了）。通常waitで不要なrequest_indexを送らず、要求waitのみindexを送る形に修正。 最終版0a56318でRust109件・Python16件＋examples3件、fmt/Clippy/release成功。旧brokerへの通常wait再確認後、稼働ジョブがない時点で正常shutdown・launchctl起動。本番revisionの成功履歴、automatic93・実効12の保持、checkpointエラーなしを確認。旧単独adapter配備は同一内容・未使用を確認して撤去。runtimeの本番policyは変更していないため明示常駐classの実GPU同居は分離brokerでの検証範囲。次のruntime固有課題は同期境界での資源再交渉と異種実モデルの協調効果検証。

### 工程協調の資源管理統合

現行cooperativeのCPU枠での起動はメモリ予約を通らず、通常GPUと重複し得る。broker管理下ではGPU/cooperativeを同じ受付・全寿命予約・ホストリスク・外部leaseの対象に統合する。cooperativeは明示memory-first classでのみ複数受付、未校正は排他。通常GPUとcooperativeは当面同一cohortに混在させない。brokerが継承する外部排他gpu.lockと、協調engineが同期済みGPU工程ごとに取得するstage.lockを分離し、既存StageGate APIで使用する。別schedulerやモデル固有処理を作らない。明示direct cooperativeは比較研究用の旧単独stage gateでありメモリ予約対象外。工程完了だけでは予約を下げない。完了条件: CPU bypass、同一予約での並列受付・予算拒否・外部lease保護・異常終了・同一stage lockの実GPU probe比較を確認し、稼働brokerを安全に切替。実モデルでの工程協調性能と動的予約の縮小/拡張は別の通過条件として残す。 実装63074a8: GPU/cooperativeの受付・全寿命lease・メモリ観測を統合し、旧CPU枠を廃止。cooperative同士のinner gate排他、2件予約内/3件予算拒否、通常GPU競合、外部直接実行拒否、CPU独立を結合試験。実Metal probe 4dispatch/chunkの5方式各3反復、全30出力の数値誤差0、開始終了正常圧力・swap/swapout増加なし。wall中央値serial228.482ms、無制御parallel142.832ms、whole_lease225.922ms、stage_lease131.627ms、broker_stage156.515ms。broker_stage全3回でpeak GPU children=2、各予約512MiB、実行終了時Metal最大128.375MiB、queue6〜7ms。gate単体median0.958us/P95 1.5us（外部負荷非統制）。whole_lease比30.7%短縮、無制御parallel比9.6%遅い。これはsynthetic probeであり実モデルの高速化ではない。[実測](assets/managed-stage.json)。Rust111件、Python16件＋examples3件、fmt/Clippy/release成功。 revision63074a8のreleaseをビルド済み。本番shutdownは既存のGROG3D/Qwenジョブがあるため拒否され、現用brokerとCLIは維持（学習101・実効12、checkpointエラーなし）。新旧のstage契約が混在しないよう配備は同時切替時まで行わない。本番未反映。

### 同期境界での動的メモリ予約

明示memory-first classのcooperative直接子だけに、StageGateの非blocking予約変更を提供する。既存profileを最大上限とし、現在の許可量だけを共通受付の合計に使う。GPU同期・一時資源の解放後にエンジンが次工程の全プロセス需要と現在Metal割当を申告し、brokerが新鮮な完全tree footprintを測定。減少は両者をカバーする場合のみ、増加は既存のメモリ受付・リスク条件を再評価した場合のみ。拒否時にGPU gateを保持して待たず、従来許可内に留まるか終了する。通信エラー時は終了し、許可不明の確保をしない。過去の生涯ピークと現在予約を混同せず、実行中の観測超過は追加受付を停止。全寿命の外部leaseは変更しない。エンジンの協力契約でありOSによるメモリ強制上限ではない。通常CLI/未知workerは従来どおり。実Metalの割当解放・他job受付・増加拒否/再許可、出力、swap、全回帰、本番稼働revisionを確認する。動的予約と異種実モデルの速度効果は区別する。 実装e841dde: 既存AdmissionPolicyを現在の許可量で評価し、全寿命上限・leaseは保持。同期境界API、実測tree/申告Metal照合、縮小・拡張拒否、観測超過の追加受付vetoとadaptive縮退、履歴集計を統合。制御結合試験では768MiB総予算に512→256MiB縮小で512MiBの後続を許可、同居時512MiBへの拡張を拒否、後続終了後に512MiBへ復帰。現在割当300MiBの申告に対する128MiB要求も拒否。Rust113件、Python16件＋examples3件、fmt/Clippy/release成功。実Metalの384MiB buffer解放・再確保と128MiB peerの3反復probeは構築して通常ai-runに投入済みだが、先行する画像推論のため待機中で結果未確認。先行jobを止めず、現用broker/CLIも維持（学習110、実効12、checkpointエラーなし）。本番反映と実GPU受入、実モデルの連携・効果検証は未完了。 2026-12-10 本番切替完了: broker e841ddeで起動し、CPU smoke成功履歴とrelease一致、automatic115・実効12・checkpointエラーなしを確認。初回probeは解放直後の縮小が拒否され失敗（[初回記録](assets/phase-reservation-initial.json)）。probe側のみ不要bufferの内容破棄・参照解放と最大2秒の予約維持下の再試行に修正し、拒否時の証跡を保存。brokerの予約条件は変更なし。本番ai-runから分離brokerを起動する実Metal 3反復で全成功: 768→256→768MiB、Metal 384.375→0.375→384.375MiB、peer 128.375MiB、peer待機184/192/265ms、各2変更、拒否3/3/4、超過なし、全buffer内容検証成功、正常圧力・swap/swapout増分なし。[再検証](assets/phase-reservation.json)。本番履歴revision e841dde、外側run3316ms・queue10ms。実モデルへの連携と異種モデルの性能効果は未検証。

### 実運用の自動学習を回復する（最優先）

12月10日12:18時点の直近6hは正常93件・実効class適用0件・並列0件。過去24h P95待機931.6秒。反復する同じ設定ラベルのAnima/WAI/DA2でも既存ファイルmetadataを全引数から拾い、要求ごとに別キーとなる。構成識別は呼出側が契約するモデル・設定・資源規模・版の非機密ラベルと実行ファイル版に限定し、個々の入力データ・出力・作業ファイルを混ぜない。実際の重みや間接依存版を自動で区別したい呼出側は従来の明示identity filesを使用する。既存のbase/明示キーは維持し、旧個別ファイルキーの観測は根拠不足のため合算しない。未知構成の同時起動や安全余裕の引下げはしない。既存の実測に基づく2観測（完全帰属1観測）・メモリ保護・速度探索を維持する。完了条件: ラベル・実行版の分離、同一設定の異なる要求ファイルの識別一致、旧新版の通常受付を異なる実エンジン・実成果物で比較して学習、待機、重複、品質、swapを確認。本番切替と通常ai-run実行の受入。特定のモデル組の優先規則は作らない。次の重点は根拠の薄いホスト割当増分と本当の資源需要を区別する帰属・混合性能制御。

実装c889774: 要求ファイルを識別から外し、既存base key・明示依存keyを維持。間接実装変更はラベルまたは明示依存で区別する契約。実エンジンP-Imageの416×608・1step refinementとBEN3 FP16 low-memory 1024背景除去、両者の要求ファイルを毎回新規作成し旧新版に各単独2件・混合3組（計20件）。各ラベルの異なるキー5→1、混合時の有効class 0/6→6/6、対応する全成果物hash一致、全波正常圧力・swap/swapout増分なし。混合重複は両版0件。wall中央値31.297→11.032秒だが外部負荷・キャッシュ非統制、両版直列のため速度改善の証拠にしない。BEN3の旧来推定は完全tree peak約3226MiBに対しホストGPU割当増分最大5609MiBで、予約11264MiB。現在余力4485〜5249MiBなどに対し要求約14282〜14336MiBで拒否。[A/B](assets/automatic-workloads-ab.json)。全Rust113件、Python19件、fmt/Clippy/release成功。本番正常停止・起動・実行履歴revision c889774確認、学習118・実効12保持。

本番ai-runでP-Image refinement、WAI VAE encode 512×768、BEN3背景除去の3種類を各単独2回→混合1組（9件）。全ラベル同一構成キー、有効class 3/3、予約2048/2048/7168MiB、単独と同じ入力の混合出力は全てhash一致、正常圧力・swap/swapout増分なし。混合16.571秒、待機0.009/14.227/12.899秒、組内の実プロセス重複0ms。外部GPU割当約12GiB、メモリ余力約2.2GiB、outstanding_reservation拒否。自動学習121・実効15、checkpointエラーなし。[本番](assets/automatic-workloads-production.json)。安全余裕・予算は変更せず、これを並列化の成功とは扱わない。今後はホストallocated/in-use両方とも他プロセス込みである点を分離し、XNUのprocess footprint/IOKit帰属、ファイルキャッシュと匿名・wiredメモリ、実測の非回収可能需要を検証してから受付計算を変更する。単純なhost in-useへの置換も根拠不足（正常単独Qwen4 72件のtree/allocated増分/in-use増分中央値1855/6188/6187MiB）。参考: https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/mach/vm_statistics.h 、https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/task.c 。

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