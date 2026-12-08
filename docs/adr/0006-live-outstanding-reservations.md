# ADR 0006: 実行中の未消費メモリ予約と競合を別々に評価する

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
