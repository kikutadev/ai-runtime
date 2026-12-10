# ADR 0006: 実行中の未消費メモリ予約と競合を別々に評価する

> Historical decision: scheduling/API portions superseded by [ADR 0013](0013-simple-memory-fit.md).

> 時間超過・終盤予約減額の追補については [ADR 0009](0009-single-broker.md) により置き換え済み。

状態: 試験採用（2026-12-08）

## 根拠
- Apple [Metal recommendedMaxWorkingSetSize](https://developer.apple.com/documentation/metal/mtldevice/recommendedmaxworkingsetsize) と [メモリ圧力](https://support.apple.com/en-ie/guide/activity-monitor/actmntr1004/mac): 物理空きページだけでは実際のメモリ効率を表さない。Metal の推奨 working set はエンジン内の参考値で、ホストの空きRAMや全プロセスの上限とは異なる。
- [Clockwork (OSDI 2020)](https://www.usenix.org/conference/osdi20/presentation/gujarati): 実測した実行時間とリソースを使い予測可能性を高める。
- [Orion (EuroSys 2024)](https://www.research-collection.ethz.ch/items/6751d4b6-de56-40e3-ba70-e3f5740c5eef) / [REEF](https://doi.org/10.1145/3768622): 演算・メモリ特性を考慮した細粒度協調。CUDAのカーネル介入・プリエンプションをMetalで利用できるとは仮定しない。
- [AntMan (OSDI 2020)](https://www.usenix.org/conference/osdi20/presentation/xiao) / [Zico (ATC 2021)](https://www.usenix.org/conference/atc21/presentation/lim): 学習ジョブ向けの動的な資源共有。推論に移植するならエンジン側の協調契約が必要。
- [PagedAttention (SOSP 2023)](https://arxiv.org/abs/2309.06180) / [llama.cpp server](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md): LLMのKVキャッシュ管理と継続バッチングは、別プロセスの無条件並列より先に評価する。
- [CONCUR (ICML 2026)](https://proceedings.mlr.press/v306/chen26fs.html): LLMのKVメモリが上限に達する前にスループットが低下することを踏まえた輻輳制御。汎用プロセスの受付ではまず同時実行の速度低下を計測し、メモリ条件と別に並列度を調整する。
- [Slurm backfill](https://slurm.schedmd.com/sched_config.html): 先頭の開始予定を遅らせず空き枠を埋める。現状は残り時間や並列時の遅延を保証できないので追い越しはまだ有効にしない。

## 決定
固定予算と古い開始時容量だけでは、実行中に生じたメモリ変化を捉えられない。現在の空き容量に対して未消費予約を照合する試験モードを追加する。既存サンプルのうち500ms以内で不完全観測が検出されていない footprint だけを最大50%割引計上する。総予算、候補の全予約、圧力、swap、観測超過条件を維持する。開始時の容量を追加受付の根拠にせず、swap比較の基準として使う。既定値0では従来方式を維持する。

## 影響と次の実験
footprint は正確な現在の物理占有量ではない。共有・圧縮・回収可能なページ、確保のタイミングによる誤差があり、割引率は暫定で安全性の証明ではない。長い単独実行のメモリ推移、未消費予約、実モデル混合時の速度・圧力を比較してから既定化する。次にエンジン側の工程別残り確保量、実測干渉行列、残り時間分布による backfill、常駐 LLM 内のバッチングを優先する。

## 追補: 実測競合の抑制
[Orion の公開実装](https://github.com/eth-easl/orion) は演算ごとの資源プロファイルを用いて協調します。[Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits) は通信の輻輳制御を応用して並列度を調整します。前者をMetalに直接移植するのではなく、まず同一構成の単独と混合の実測を分離します。後者の単純な応答時間比は異種・長短混在ジョブにそのまま適用できません。明示された不利な組だけを memory_first でも除外し、未知組は容量・圧力条件内で試せるようにします。履歴の重複区間から比較候補を抽出し、同じ実行条件の反復を得るまでは自動適用しません。

## 追補: 短い要求の応答と長い処理への干渉
[NVIDIA Triton の iterative sequence batching](https://docs.nvidia.com/deeplearning/triton-inference-server/user-guide/docs/user_guide/batcher.html) は要求を反復境界で再スケジュールする方式です。[GSLICE](https://doi.org/10.1145/3419111.3421284) は応答時間制約を維持しながら資源配分・バッチを適応させます。[Apple Metal CPU/GPU synchronization](https://developer.apple.com/documentation/metal/synchronizing-cpu-and-gpu-work) の command buffer 完了境界・非同期投入を使えば、対応エンジンでは全プロセス単位より細かい制御を検証できます。まず既存の並列受付で長短混合の全完了・後続応答・先行時間を測り、同時開始と時間差開始の記録を分離します。短い要求を高速化しても先行処理が極端に遅くなる方式は採用しません。CUDA MPSやGPUカーネルの横断プリエンプションをMetalで利用できるとは仮定しません。

## 追補: 構成別の並列度と飽和
[Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits/blob/main/README.md) は応答時間から輻輳の兆候を検出します。[Apple Metal Compute](https://developer.apple.com/videos/play/tech-talks/10580/) はリソース共有でメモリ帯域消費を減らすこと、依存しない小規模なdispatchを重ねることを説明しています。別プロセスの推論では帯域・計算資源・重み共有の有無が異なるため、空き容量やネットワーク向けの応答時間比だけで並列度を決めません。同一ラベルの反復でjobs/sの改善を評価し、構成別のcohort上限で他の重い処理への拡大を防ぎます。限界改善の閾値5%は暫定値です。履歴から候補を得て実測で検証し、手動でpolicyに反映します。未知条件の自動拡張、オンライン制御、異種組の応答時間制約は引き続き研究します。

## 追補: 予約不足とGPU飽和の分離、常駐方式への移行
4〜8件の投入では、6件以上の完全な同時実行を再現できなかった原因は主に cohort_headroom の不足でした。GPU飽和と誤認せず、判定に使った予約とheadroomの差を追加計測なしで記録します。[Metalの非同期I/O](https://developer.apple.com/documentation/metal/resource-loading) はストレージロードとGPU処理の重複、[Metal Compute](https://developer.apple.com/videos/play/tech-talks/10580/) は同一リソース共有による帯域削減を説明しています。別プロセスの複製を増やし続けるより、対応エンジンではモデルを常駐させ、重み共有と要求単位制御を比較する価値があります。[MLX-LM server](https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/server.py) のBatchGenerator、[llama.cpp server設計](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README-dev.md) のslotとbatch処理を参照します。常駐APIの応答終了だけでGPU完了とみなさず、エンジン内部の完了・キャッシュ使用量・取消・異常時の回収を検証対象にします。

## 追補: 予約割引の適用条件と重み共有
6件同時投入では開始時予約・未消費予約の双方で6並列が成立し、割引額は0だったため、新方式の速度改善は証明できていません。既定値は変更せず、時間差投入で既確保分が観測された場合を次に比較します。Appleの[Metal memory footprint](https://developer.apple.com/documentation/metal/reducing-the-memory-footprint-of-metal-apps)ではMTLHeapによる割当再利用と破棄可能なリソースの指定、[Metal residency sets](https://developer.apple.com/documentation/metal/simplifying-gpu-resource-management-with-residency-sets)では作業集合の常駐制御が説明されています。[Zico](https://www.usenix.org/conference/atc21/presentation/lim)は訓練時の確保と解放のタイミングを利用してメモリを共有します。Metal版P-Image textは36層の重みを逐次読み込むため、全重みを常駐させるより、層ごとに複数要求で重みを共有するbatch処理を次の比較候補とします。要求ごとの完了・取消・出力品質・メモリピークを検証し、重み共有を単なるプロセス常駐と区別します。

## 追補: 異種混合の個別遅延と層重み共有
[FlexGen (ICML 2023)](https://proceedings.mlr.press/v202/sheng23a.html) は層重みの再利用とロード順序を工夫し、容量制約下のスループットを高めます。Appleの[Metal Compute](https://developer.apple.com/videos/play/tech-talks/10580/)も同一リソース共有による帯域削減を説明しています。P-Imageのテキストエンコーダーでは層ごとに重みを読み込み、各要求固有のattentionを実行するため、層重みだけを共有する方式を候補にします。要求間のattention混入を防ぎ、個別出力の一致を検証する必要があります。今回はエンジンを改変せず、Illustriousとの混合実行を検証しました。全完了の改善だけで個別遅延を隠さないよう、同負荷帯の単独と混合の実行時間をクラス別に表示します。

## 追補: 終端観測による予算の自動補正

[Kubernetes VPA](https://kubernetes.io/docs/concepts/workloads/autoscaling/vertical-pod-autoscale/) は履歴使用量・ピーク・ばらつきに基づき推奨量を計算します。[Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits) は実行時の輻輳に応じて同時処理枠を調整します。ai-runtimeではホスト共有メモリのため、サービスの応答時間比をそのままメモリ確保へ適用せず、終端時の観測リスクで追加を止め、同一クラスの正常な単独実績から復帰する方式を採用します。校正の2倍・128MiB丸めを共用し、総予算や明示上限は自動拡大しません。学習値の自動永続化、未登録クラスの自動登録、3以上への自動再拡大は今回採用しません。実行中のプロセスを終了する制御でもありません。

## 追補: 適応状態の永続化

前節の自動永続化を採用しない判断を更新します。[Kubernetes VPA recommender](https://github.com/kubernetes/autoscaler/blob/master/vertical-pod-autoscaler/docs/components.md) はチェックポイント等から履歴を復元します。ai-runtimeでは全履歴の再読込や設定ファイルの書換えを避け、正規化した設定と学習差分をprivate stateに保存します。設定を変えた場合は旧学習値を引き継がず、変更前の補正値は履歴から確認できます。保存失敗時は追加受付を止めます。再起動時の安全側の制約を維持し、通常完了に追加書込を発生させません。設定変更で学習がリセットされる点、強制終了前の未確定観測が失われ得る点は制約として残します。[Linux PSI](https://www.kernel.org/doc/html/v6.6/accounting/psi.html) の資源待ち時間は今後の評価参考としますが、macOSの圧力値やGPU使用率と同一指標ではありません。

## 追補: 実績を利用した段階的な並列復帰

[Netflix AIMDLimit](https://github.com/Netflix/concurrency-limits/blob/main/concurrency-limits-core/src/main/java/com/netflix/concurrency/limits/limit/AIMDLimit.java) と [Google SRE の過負荷制御](https://sre.google/sre-book/handling-overload/) を参考に、異常時の縮退と正常時の段階的増加を分離します。ネットワーク要求とは異なり、同種GPUジョブでもメモリ帯域・入力・モデル状態で処理能力は変化します。2並列への復帰後は、現在の正常な同種独立コホートの反復と既存の有利な実測曲線を根拠に1枠ずつ復帰します。設定上限、総予算、既存の追加受付条件を維持し、未知構成の自動探索は採用しません。基準時間は過去の計測値であって次の並列数の性能保証ではなく、復帰先での継続性能の監視は次の課題です。制御試験の実測は adaptive-ramp-benchmark.json を参照します。

## 追補: 実GPUでの復帰と基準の鮮度

実モデルの過小予約試験は1→1024MiB、4→1→2並列に復帰し、3並列への拡張は過去の2並列基準1315msに対して実測中央値1962msであったため拒否しました。外部GPU負荷非統制なので原因は確定していません。[Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits/blob/main/README.md) のGradient2は短期と長期の遅延傾向を比較します。[Understanding GPU Resource Interference One Level Deeper](https://doi.org/10.1145/3772052.3772270) は単純なGPU使用率・競合モデルが性能を誤評価し得ることを指摘しています。過去の基準値に合わせて無条件に閾値を緩めず、負荷帯や個別遅延を含む反復比較を次に優先します。拒否理由を明示し、状態不変の拒否では永続化を省略します。

## 追補: I/OとCPU時間を切り分ける

[Apple rusage_info_v4](https://developer.apple.com/documentation/kernel/rusage_info_v4) の既存プロセス観測を拡張し、ディスクI/O、ページイン、CPU時間を同時に記録します。追加ポーリングを避け、CPU時間はMach timebaseを使って換算します。GPU使用率やホスト全体のキャッシュ容量だけでは個別ジョブの遅延原因を判断できません。生存ツリーの観測下限を診断に使い、同一負荷帯・同一構成の反復で確認するまでは性能基準を自動更新しません。

## 追補: 条件別の基準候補

[NVIDIA Perf Analyzer](https://docs.nvidia.com/deeplearning/triton-inference-server/user-guide/docs/perf_analyzer/docs/benchmarking.html) の並列度別の処理能力・応答時間計測と、[Netflix Gradient2](https://github.com/Netflix/concurrency-limits/blob/main/README.md) の短期・長期傾向比較を参考にします。実GPUで約7GiB読み込みの有無による速度差を確認したため、同一開始GPU負荷帯と事後読み込み区分で直近の正常な反復を比較します。条件別基準は候補として出し、事後I/Oを事前の受付条件と混同せず、証拠不足の構成のpolicyを自動更新しません。

## 追補: キャッシュの局所性を受付に利用する

[ServerlessLLM (OSDI 2024)](https://www.usenix.org/conference/osdi24/presentation/fu) は重みの保存階層を考慮して起動時間を予測します。[Apple mincore](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/mincore.2.html) はマップしたページの常駐状態を問い合わせます。Macでは複数GPUへの配置ではなく、既存のOSページキャッシュを観測し、モデルを新たに保持しない方式を採用します。P-Image conditionは重み全体の約82%の常駐で追加の大きな読み込みが観測されなかったため、100%の常駐や固定の全構成共通閾値を要求しません。キャッシュ常駐率から通常のメモリ受付を緩和せず、まずbackfillの時間見積だけに利用します。cold実績が少なく外部GPU負荷も非統制なので、全体の高速化やcoldの遅延防止は追加反復で検証します。

## 追補: 実行中の時間超過と追加受付

[Netflix Adaptive Concurrency Limits](https://github.com/Netflix/concurrency-limits) は遅延を輻輳の信号に使い、[Paella](https://doi.org/10.1145/3600006.3613163) と [REEF](https://www.usenix.org/conference/osdi22/presentation/han) はGPUカーネル単位の競合制御を行います。既存の独立Metal CLIでは安全なカーネルプリエンプションや進捗率は取得できません。そこで既存の受付経路に、明示した経過時間閾値を超えた並列経験済みジョブがいる間だけ追加を止める限定機能を設けます。無条件の同時数削減、タイムアウトによる強制終了、全履歴走査は行いません。CPU制御試験では重複が解消する一方、後続待機と全完了が増えるため、GPU実測で利益を確認するまで既定無効とします。実行時間だけで競合原因を特定できないこと、到着がない場合は効果がないことを制約として残します。

## 追補: LLMと画像生成の工程別性能比較

[Sarathi-Serve (OSDI 2024)](https://www.usenix.org/conference/osdi24/presentation/agrawal) はprefillを分割し、継続中のdecodeの停滞を抑える方式を示します。[DistServe (OSDI 2024)](https://www.usenix.org/conference/osdi24/presentation/zhong-yinmin) はprefillとdecodeの要求特性を分けて評価・配置します。単一Macでは複数GPU配置ではなく、工程ごとの時間・帯域競合を測り、エンジンの協調境界で制御する方向を採用します。CPU限定のLLM実測では生成速度の差より起動から最初の可視出力までの差が大きく、プロセス全体の経過時間だけでdecodeの競合を判定することは不適切です。可視出力までの時間、prompt/decode、broker待機、全完了、ツリーメモリを分離し、実GPU混合の比較を先に行います。GPUカーネルの自動プリエンプションや工程制御の優位性は未検証です。

## 追補: プロセスfootprintとGPU割当の観測差

Qwen2.5-0.5B Q4_K_MのGPU単独3試行では、プロセスツリーの観測ピークは約101〜107MiB、ホストGPU割当は開始前から約1.06〜1.08GiB増加しました。Metalのホスト全体割当と個別プロセスのphysical footprintは別の量であり、足し合わせても正確なユニファイドメモリ使用量にはなりません。予約の過小評価を避けるため、オフラインの試験候補は既存のfootprint由来予約と正常なbroker単独時のGPU割当増分由来予約の最大値を使います。外部利用者が混ざる可能性があるため、ホスト増分からオンラインで個別予算を増減させず、両方の推定値と観測件数を提示します。既存の圧力・swap・実行中の予約監視は変更しません。推論競合は[Understanding GPU Resource Interference One Level Deeper](https://doi.org/10.1145/3772052.3772270)のように複数資源の感度を区別して評価する必要があり、[REEF](https://www.usenix.org/conference/osdi22/presentation/han)のプリエンプション機構がそのままMetalで利用できるとは仮定しません。

## 追補: 共有ホスト観測とリスク保持

[NVIDIA DCGMの共有収集](https://docs.nvidia.com/datacenter/dcgm/latest/learn/getting-started-for-application-developers/index.html) と [Linux PSI](https://kernel.org/doc/html/v6.7/accounting/psi.html) の累積圧迫の考え方を参考に、ホスト全体の同じ観測をジョブごとに繰り返す方式を廃止する。既存broker watchdogと境界観測を用い、瞬間値が正常化しても確認済みのリスクを稼働中コホート内で保持する。別サービスや永続的な全体上限の縮退は導入しない。macOSの観測指標はLinux PSIと同一ではない。同期checkpointが受付に与える影響と、実GPU性能・観測間の短い圧迫は追加検証が必要。

## 追補: 不可逆な終盤の予約減額

[Salus (MLSys 2020)](https://proceedings.mlsys.org/paper_files/paper/2020/hash/d9cd83bc91b8c36a0c7c0fcca59228f2-Abstract.html) はGPU処理の永続・一時メモリを分ける。独立したMetal CLIで全GPU割当を管理するのは困難なため、初めは明示的な単方向の終盤通知と完全ツリー観測の組合せのみ採用する。瞬間的なfootprint低下から将来の必要量を推測して予約を下げない。再拡張の要求待ちによるデッドロックを避けるため、再拡張を許すプロトコルは未導入。開始時予約からの減額と現在headroomを使用し、同じジョブのfootprint creditを重ねない。GPU実エンジンの契約や性能を実証するまでは既定無効。

追補: 実P-Imageの過去13件中6件ではVAE中に累積footprintピークが増えた。累積値が同じ7件も、denoise終了時の現在メモリと後続ピークは不明。したがってdenoise終了を単純な予約減額条件にしない。Appleの[MTLDevice.currentAllocatedSize](https://developer.apple.com/documentation/metal/mtldevice/currentallocatedsize) とプロセスfootprintを別々に工程境界で観測し、同じ画像・latentのハッシュとともに校正する。サンプルの最大は観測下限であり、GPUメモリとfootprintを合算せず、実測とエンジンの解放契約が確認されるまで減額を無効とする。

追補: P-ImageのMetal RuntimeとautoreleasepoolをCPUエンコード前に破棄した。Appleの[retainedReferences](https://developer.apple.com/documentation/metal/mtlcommandbufferdescriptor/retainedreferences)が示すようにコマンドバッファもリソースを保持するため、GPU完了とオブジェクト寿命を分離せず確認する。小規模実画像および4MP VAEのCPUエンコードは約4/29msに留まり、250ms watchdogによる終盤予約再配分の恩恵は期待しにくい。通知を追加するより長時間の低メモリ工程の特定を優先する。局所的な減額の有効性は同じ観測値とcreditで減額なしの受付判定を行い、残り時間と併せて評価する。

追補: 運用の待機理由の大半がunknown_classであり、既知のメモリ余力を増やすだけでは解消しない。実行中の未登録ラベルと先頭側の未登録ラベルに直接の待機を帰属させ、校正する構成を特定する。[Triton Model Analyzer](https://docs.nvidia.com/deeplearning/triton-inference-server/user-guide/docs/perf_benchmark/model-analyzer-README.html) のメモリ・スループット・遅延制約付き構成探索を参考に、登録候補と実測混合の検証を分離する。shortest指定時のバックフィル候補を実効コスト順にするとCPU制御試験では短い要求の応答が改善する一方、全完了が悪化した。FIFOを既定とし、shortestは応答重視の明示指定だけに適用する。

追補: 自動学習後の固定2枠を廃止し、実完了率を使う段階的な探索へ移行する。[Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits/blob/main/README.md)の負荷フィードバック、[Triton Model Analyzer](https://github.com/triton-inference-server/model_analyzer/blob/main/docs/config_search.md)の制約付きhill climbing、[CONCUR](https://proceedings.mlr.press/v306/chen26fs.html)の容量枯渇前の性能退行という観点を参考にした。独立コホート・同負荷帯の実完了率を用い、GPU利用率だけで増減しない。連続補充で観測不能になる場合に限り観測境界を設け、通常のrolling補充を挟む。GPUカーネル制御やKVキャッシュ信号を実装したという意味ではない。

追補（観測方式の置換）: 観測のための同種受付保留は24件CPU対照で全完了を悪化させた。実処理を意図的に待たせる方式を廃止し、[Littleの法則と処理率・滞在時間の関係](https://www.cs.cmu.edu/~osogami/thesis/html/node77.html)を参考に、起動・終了イベントから実行中の平均稼働枠と処理時間を得る。小さい並列数の参照がない場合は強制直列化せず、安定した観測と余力があれば次の1枠を探索する。過去の独立組wallは新しい等価処理時間と混ぜない。過去の計測結果は実測JSONとGit履歴に残す。

追補（帰属の分離）: Appleの[Metal Performance HUD metrics](https://developer.apple.com/documentation/xcode/understanding-metal-performance-hud-metrics)はプロセスのメモリとMTLDevice.currentAllocatedSizeを区別する。実機IORegistryのAGXDeviceUserClientにはAppUsageの実行時間情報はあるが直接のプロセス割当値は確認できなかった。ホストの割当増分を個別推論に帰属せず、対応エンジンの明示確保時の高水位とツリーfootprintの最大を使用する。GPU内部の暗黙割当や物理常駐を網羅するものではない。未対応プロセスへの注入や非公開API依存は採用しない。

追補: [Kubernetes VPA](https://kubernetes.io/docs/concepts/workloads/autoscaling/vertical-pod-autoscale/)の履歴を用いた資源推薦と古い観測の減衰を参考に、帰属が確かな正常単独3件だけで過大な自動予約を再資格化する。減衰ヒストグラムは導入せず既存の2倍余裕と128MiB単位を維持する。P-Imageの実測では読込量によって同じ2並列でも19.95秒と2.90秒の差があり、GPU負荷帯だけで比較しない。既存の読込帯関数をオンライン・オフラインで共用する。

追補（異種混合）: [iGniter](https://arxiv.org/abs/2211.01713) と [Understanding GPU Resource Interference One Level Deeper](https://doi.org/10.1145/3772052.3772270) の競合を区別する考え方を参照した。同種の自動上限を混合グループへ外挿した試験は、LLM+画像工程2件で全完了時間を3.294→10.465秒に悪化させた。外部負荷非統制・各1回なので因果は未確定だが、通常受付に採用する根拠がないため変更を棄却。同種上限・明示上限をそのまま維持し、混合固有の観測を取得する。個別のメモリ余裕と性能競合を混同しない。

追補（エンジン内非同期化）: [Metal Best Practices: Command Buffers](https://developer.apple.com/library/archive/documentation/3DDrawing/Conceptual/MTLBestPracticesGuide/CommandBuffers.html) および [Resource synchronization](https://developer.apple.com/documentation/metal/resource-synchronization) に従い、同一キューで追跡対象の共有活性バッファの依存を維持し、重み2組をGPU完了後にのみ再利用する。スレッドを追加してCPU待ちを隠す代わりにcommand bufferを非同期投入する。GPU時間とホスト待ちは個別に報告し、GPUのドライバレベルのプリエンプションは主張しない。[REEF](https://www.usenix.org/conference/osdi22/presentation/han) はカーネル中断まで踏み込む研究だが、公開Metal APIだけで同等の制御が可能とは限らないため、まず完了境界で制御する。実GPU対照が済むまでは実験モードとする。

追補（重み共有）: 2スロット非同期版は待ち時間を減らしたが全完了時間の利益は確認できず、既定化しない。プロセス並列は同一モデルの重みコピーとGPU処理投入を重複させるため、まずエンジン内で独立リクエストをtoken軸にまとめる。P-ImageではRoPEの位置とcausal参照範囲、connectorのsinkを各シーケンスに分離し、4件の実モデル出力が単独と一致した。参考: [Apple Metal Best Practices: Triple Buffering](https://developer.apple.com/library/archive/documentation/3DDrawing/Conceptual/MTLBestPracticesGuide/TripleBuffering.html)、[Sarathi-Serve](https://www.usenix.org/conference/osdi24/presentation/agrawal)。後者のbatchingとprefill/decodeの干渉を区別する設計を参照するが、本実装は画像のテキスト条件付けであり、LLMの継続batchingを実装したものではない。明示バッチは既存の予約・メモリ保護を通す。異なるCLIを勝手に統合しない。

追補（論理仕事量とバッチの受付）: [Triton dynamic batcher](https://docs.nvidia.com/deeplearning/triton-inference-server/archives/triton-inference-server-2620/user-guide/docs/user_guide/batcher.html) は最大サイズとqueue delayを別々に制約し、[Orca](https://www.usenix.org/conference/osdi22/presentation/yu) はiteration-level schedulingとselective batchingを提案する。ai-runtimeでは独立CLIのargvを推測して結合せず、対応エンジンから論理仕事量を受け取る。既存のメモリ予約はプロセス単位のまま維持し、実バッチサイズとtoken数に対する性能・メモリ曲線が揃った後に受付を設計する。手元のllama.cpp 99cb213のggml-metal-device.mにはページ境界へ揃えたnewBufferWithBytesNoCopyとmaxBufferLengthを超える場合の重複viewがある。次の低レイヤー候補だが、マップされた大容量重みのGPU参照寿命やページ常駐が現在の低メモリ性を損なう可能性があるので、未検証で既定化しない。
