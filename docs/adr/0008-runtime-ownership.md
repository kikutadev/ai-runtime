# 0008: Broker の実行状態と受付判断の所有権

> Historical decision: scheduling/API portions superseded by [ADR 0013](0013-simple-memory-fit.md).

> 独立batch/rolling維持と終盤予約減額については [ADR 0009](0009-single-broker.md) により置き換え済み。

## 背景

broker の serve が IPC、要求処理、ジョブ回収、受付、lease、学習更新を同時に扱っていた。常駐モデルや工程単位の実行を追加する前に、誰が状態を変更するかを明確にする必要がある。

## 決定

- 単一の Runtime がジョブ、GPU lease、policy、cohort、host sampler、終了状態を所有する。ジョブの回収が lease の破棄より先になるフィールド順を維持する。
- Unix socket と kqueue の serve は要求配送とイベント待機を担い、状態を直接書き換えない。
- admission の select_next は Empty / Blocked / Retry / Ready(AdmissionGrant) を返す。Ready は対象IDと予約の根拠を含むが、子プロセス起動と lease 取得は Runtime のみが行う。
- 現時点の受付閾値、計測間隔、IPC契約、履歴、既存CLIとRust/C APIは変更しない。受付の中にはまだ観測と待機記録の副作用があるため、次に観測値の入力契約と判定を分離する。

## 受付判断の入力境界

SchedulingJob は順位・クラス・時刻・backfill履歴だけを借用し、子プロセスや Recorder を持たない。ReservationSnapshot は開始時と現在の headroom、稼働中の割当credit、解放済み予約を一つにまとめる。通常受付・backfill・解放なしの反実仮想は同じ観測を参照し、反実仮想だけ解放量を0にする。評価はジョブ状態を変更せず、ファイル常駐率だけ必要時に関数として注入する。観測・失効確認・待機記録を select_next で行う。これにより実GPUを起動せず固定入力から順序・予約・公平性を検証できる。既存の閾値・欠測時の拒否・測定周期は変更しない。履歴の再生用入力への変換は別途検証する。

## 設定・完了・実行経路の境界

PolicyConfig はオペレーターの設定を保持し、学習は LearningState の有効profile・回復状態を更新する。設定profileは適応policyでも通常は借用し、補正が必要になったprofileと自動発見profileのみLearningStateが所有する。AdmissionPolicy は設定・有効profileの借用だけを持ち、学習状態やcheckpointを操作できない。checkpointは設定との一致を検証し、従来のschema 1を維持する。

Recorder は観測・完了記録を担当し、CompletionObservation を作成する。Policy の完了判断は固定された時刻と観測を入力に更新を返し、書込みは別メソッドで行う。保存失敗による追加受付停止と、子回収→制御更新→履歴保存の順序は維持する。原子的なJSON永続化は storage に集約した。

Resource は排他GPU・協調GPU・CPUの起動契約を統一する。broker、client、foreground supervisorはkernelのkqueueとシグナルガードを使用する。offline DP、rolling、測定済みbrokerは同じ measured_group_time の適格性判定を使用する。既存CLI・Rust/C APIは維持する。

## 子プロセスの寿命と容量境界

brokerのleaseは親だけでなくGPU子にも継承する。fork後の子でのみFD_CLOEXECを解除し、親のFD属性は変更しない。CPU/cooperative子を起動してもleaseを引き延ばさない。取消・異常回収ではwaitid(WNOWAIT)によりリーダーPIDを保持したままプロセスグループへSIGKILLを送り、wait4による直接子の状態とRSSを回収する。子孫の終了待ちや分離したグループの追跡は行わない。FDを閉じるエンジンのbroker強制終了を完全に保護するには別の監督機構が必要になるため、現時点で追加しない。

policyとjobsの応答は複数の有効な観測を集約するため、1MiBの要求上限とは別に8MiBの応答上限を使用し、上限超過は明示的なエラーとする。既存JSON構造・接続上限は維持する。個別履歴は既存読取上限64KiBを保存にも適用し、実際に読み取るバイト数も制限する。checkpointとpolicyは4MiB。待機者がいない完了時の応答生成やJSON値の不要な複製を避ける。

## 採用しなかった案

全面置換や別brokerへの移行は既存実測との比較と稼働中の運用を難しくする。別プロセス・クレートや汎用イベントバスを追加する必要もない。単一の実行状態を保ったまま境界を段階的に変更する。

## 影響

IPCを介さない状態・受付の検証を追加しやすくなる。性能向上を直接意味しない。比較用 direct / batch / rolling と通常のbrokerは起動・受付の共通部品を共有するが、foregroundの終了コード・出力・lease寿命と常駐brokerの管理契約は同一ではない。無理にIPCへ置換しない。常駐要求・工程単位のスケジューリングと、過去履歴からの完全な判定再生は別の機能契約を必要とする。