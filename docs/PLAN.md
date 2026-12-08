# 開発計画

2026-12-08 初版。目標は [SPEC](SPEC.md) が正本。下記は実装計画と検証ゲートであり、達成実績ではない。

## 0 — 立ち上げ
- [x] コンセプト、責任分界、評価方法、OSS 方針の初版を作る。
- [ ] 既存ツールの追加調査とソース確認（vLLM/MLX-LM/Ollama 等の内部スケジューラー、横断スケジューラーの先行例）。
- [ ] ライセンスと正式名称を公開前に決定。

## 1 — まず性能の事実を測る
- [ ] Apple Silicon で2種類以上の画像生成 CLI と LLM の再現可能なジョブセットを作る。現行コマンド・設定は実コードから確認。LLM は単発 CLI の実生成と streaming、TTFT、tokens/s、画像生成との混合比較を優先。常駐 server の request-level adapter は別途検証。
- [ ] 単独、直列、無制御同時（2/3 jobs）、cold/warm を測る。GPU・CPU・メモリ圧力・swap delta・ジョブ時間・品質を記録。FHD 以上の実利用解像度を含める。短いスモーク試験は別枠。
- [ ] 反復（最低3回、ばらつきが大きい場合は増やす）と順序を入れ替える測定。熱・外部負荷・失敗率を記録。基盤の効果と個別モデル更新を混同しない。
- [x] I/O Kit・Mach・sysctl による GPU/CPU/memory/swap の軽量サンプリングと取得時間の計測。
- [x] Metal compute probe（2種類の演算負荷、GPU 時間と出力のサンプル検証）と比較ツール。
- [ ] Instruments / Metal の詳細な帯域・演算器の計測対応、外部負荷統制と実推論の反復。

## 2 — 最小の動く基盤
- [x] 最小の GPU lease: Rust CLI、カーネルの flock、CPU バイパス、非ブロッキング取得、exec による引数と終了状態の維持。常駐 broker との比較基準にする。
- [x] CLI の統合テスト（排他、解放、終了コード、シグナル、引数、権限）と比較ベンチマークの初版。標準ワークロードは sleep であり推論実測ではない。
- [x] kqueue supervisor で直接の子の終了まで FD に依存せず lease を保持し、exec 方式との起動コストを比較。
- [ ] 親の異常終了・子孫プロセス・端末 job control のライフサイクルを扱う。
- [x] Rust CLI + ローカル broker（Unix socket / kqueue）。GPU lease、CPU 別枠、優先度と aging、状態・ログ、wait / cancel。
- [x] broker に実測プロファイルを接続し、独立 submit 間で最大3 GPU 並列とメモリ圧力による追加抑制。IPC / RSS / Metal / sleep の比較。
- [x] broker の多重起動防止、ジョブ失敗、優先度、ログ、取消、外部 lease との共存、独立 submit の並列化を統合試験。
- [x] 切断 wait の回収と135接続の反復試験、broker の子終了通知の復旧 wakeup。
- [ ] 多数の同時 submit、長時間の公平性、異常終了・再起動時の復旧、ログ容量管理、実推論の設定・出力比較。
- [ ] 基盤なしとの比較で単独実行オーバーヘッドを測る。暫定目標は長いジョブで中央値 1% 以下、制御プレーンのレイテンシは別計測。未達なら原因を明示。
- [ ] 完了条件: 2種類以上のエンジンを既存実装を変更せず実行でき、終了コード・成果物・設定を維持し、比較可能な実測を公開可能な形で残せる。

## 3 — 適応スケジューラー
- [x] Metal 3クラスについて単独・2並列・3並列の19組の校正、別バッチでの比較。外部負荷を統制した再試験は未完了。
- [x] 実測プロファイルと申告メモリ予算による最大3並列の wave 計画（部分集合 DP）、dry run と kqueue による実行。未計測・不利な組み合わせは除外。
- [x] rolling 受付、子終了イベントでの空きスロット再利用、メモリ圧力による並列追加抑制、制御試験と Metal 6ジョブ比較。各試行前後の telemetry を記録。
- [ ] 実測メモリピーク、外部 GPU 負荷の時系列との対応、計測の分散に基づく保守的な判定、4並列以上、残り時間・ステージ推定、オンライン予測更新。
- [ ] FIFO 排他に対して並列度の探索、優先度/aging、資源推定、外部負荷、モデル常駐・再利用を個別に比較。
- [ ] 固定した混合ワークロードで、最良の単純方式との比較。総完了時間を短縮するか、同等の総時間で P95 対話待ち時間を短縮する Pareto 改善を確認する。暫定研究目標は代表的な競合ケースで 10% 以上の改善。条件により直列が最適ならそれを選ぶ。絶対値は baseline を見て確定。
- [ ] 基準ワークロードと別の未学習ワークロードを使い、過学習・飢餓・メモリ圧力悪化を確認する。

## 4 — 協調実行の限界
- [x] Rust library/C ABI の stage gate と通常 GPU lease の共有、broker の cooperative 受付。Swift Metal probe 2プロセスで動作・出力・取得コスト・粒度別速度・RSS を検証。
- [x] opt-in 環境契約（cooperative run/submit、全プロセス lease の二重取得拒否）と実エンジン用成果物 hash / peak memory 比較ベンチマーク。
- [x] 独立した検証用ビルドの実画像生成エンジンで GPU 投入経路を監査し、テキストエンコードと 1920×1088 VAE デコードの4方式で出力の完全一致を確認。常駐 broker からテキストエンコーダー2件も検証。
- [ ] 実エンジンへの永続的な任意接続、全 denoise / end-to-end 生成の回帰検証、同一条件での反復速度・メモリ比較。今回の実モデル工程の比較は各1回、外部負荷が不統制のため性能改善の証明ではない。
- [x] 合成 Metal workload でコマンドバッファ粒度1/4/16/32、直接並列・全プロセス lease・stage lease・broker stage の比較。
- [ ] 実モデルでの工程、投入量、バッチング、キャッシュ、帯域競合の実測。stage 優先度、公平性、メモリ予約、残り時間推定、オンライン粒度選択。
- [ ] 理想的な既知ジョブ時間に基づく offline schedule を比較上限の参考とする。物理的限界を達成したとは実測なしに主張しない。新しい最適化を採用する度に品質と単体性能を回帰検証する。

## 5 — OSS 公開 (v0.0)
- 初回公開は実用可能な foreground CLI / history を主機能とする。broker / policy / stage は experimental。全研究項目の完了を待つ必要はない。
- 公開ゲート: MIT候補の確定、クリーンなソースからの locked build/install/test、英日README、依存ライセンス、非機密の性能データ、失敗時の制約、公開する全 Git object / metadata の確認。
- 既存の開発リポジトリに過去の削除済み object が残る場合はそのまま公開しない。公開用の新規リポジトリに監査済みスナップショットのみを移す。
- [x] 英日 README、MIT 公開候補、依存ライセンス確認、CLI 配布のソースパッケージ検証、対応環境・制約の記載。
- [ ] 公開先の確定とクリーンな Git スナップショットの移行、公開タグ v0.0（Cargo 0.0.0）、公開先からの再検証。外部 UI・MCP は別クライアントとして任意連携。
- [x] README に有利・不利な実測と測定限界を記載。実装済みの機能のみ。
- [ ] 公開前レビュー後にリポジトリ公開。

## 日常利用への移行
- [x] 独立 CLI 用の記録付き run、共通 lease と supervisor、実行前/中/終了時の集約 telemetry と終了状態の永続化。既存 argv、stdio、終了状態を維持。
- [x] 記録集計、待機/実行時間、失敗/未完了、強制終了時の継承 lease、同時記録の検証。
- [x] broker の共通履歴、wait4 の子別ピーク RSS、起動元 PID/生成時刻による未完了分類、source 別・成功時の実行時間集計。
- [x] 実画像生成の全工程（1024×1536、4 step）で記録付き run と既存 run の PNG/初期noise/latent 完全一致（各1回、速度改善の証明ではない）。
- [x] supervisor のシグナル受信保持と復旧 wakeup、回帰試験。
- [ ] batch への共通履歴、容量管理、条件別の反復データによる比較、混合実推論の broker 完了試験、オンライン学習。初期段階では自動並列化しない。
- [ ] 実際の利用経路の段階導入。常駐 API はサーバーの完了境界が確認できるまで一律にラップしない。

## 次の作業
プロファイル誘導方式を、外部 GPU 負荷を統制した測定と実推論で検証する。rolling 方式の残り時間推定と実測資源量による判定、4並列以上の評価、常駐 broker の受付精度、実エンジンへの永続的な opt-in 接続と end-to-end 生成、計測条件の統制、耐久性を進める。個別モデルの高速化タスクとは分ける。外部負荷を記録し、排他が確保できない場合は測定をやり直す。

## 参考資料（初期調査）

- Apple: [Metal command buffers](https://developer.apple.com/documentation/metal/mtlcommandbuffer), [GPU timeline](https://developer.apple.com/documentation/xcode/analyzing-apple-gpu-performance-using-a-visual-timeline), [GPU counters](https://developer.apple.com/documentation/xcode/analyzing-apple-gpu-performance-using-counter-statistics) — 観測手法と投入境界の確認。
- [vllm-metal](https://github.com/vllm-project/vllm-metal) — 既存推論サーバー内の scheduler、paged KV cache、batching。
- [Ollama FAQ](https://github.com/ollama/ollama/blob/main/docs/faq.mdx) — モデル常駐と要求キュー。

これらの機能を再発明することは目的ではない。初期文献調査であり、競合調査の完了や独自性の証明ではない。
